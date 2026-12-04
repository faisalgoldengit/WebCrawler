package org.example.data

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import redis.clients.jedis.Jedis
import redis.clients.jedis.JedisPool
import redis.clients.jedis.JedisPoolConfig
import redis.clients.jedis.exceptions.JedisNoScriptException
import redis.clients.jedis.params.ScanParams
import redis.clients.jedis.params.SetParams
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import io.micrometer.core.instrument.MeterRegistry
import org.example.metrics.RedisMetrics
import java.util.concurrent.ConcurrentHashMap

private val log = org.slf4j.LoggerFactory.getLogger("RedisClient")

// Redis key names shared by the crawler and the API (and interpolated into the Lua scripts), so no process
// uses its own literals.
//
// Per-host frontier (at-least-once):
//   frontier(host)             LIST   URLs waiting for this host. Producers LPUSH, CLAIM RPOPs (FIFO)
//   DOMAINS_READY              ZSET   host -> epoch ms when it may next be claimed (hold expiry or cooldown end)
//   DOMAINS_HOLDER             HASH   host -> workerId currently holding it (fences late RELEASEs)
//   ALLOWED_HOSTS              SET    crawl scope; a seed adds its host, links to other hosts are ignored
//   FRONTIER_SIZE              STRING total URLs across all frontier lists (gauge)
//   CLAIMED                    STRING URLs claimed so far (page cap)
//   processing(workerId)       LIST   "host\turl" the worker is handling (at most one); removed only on completion
//   alive(instanceId)          heartbeat with a TTL; when it expires the instance's processing lists are reaped
//   ATTEMPTS / DEAD            HASH url -> recoveries / LIST of URLs recovered more than MAX_ATTEMPTS times
//   LEGACY_QUEUE               the pre-frontier shared queue; only drained by the migration now
//
// Note: FRONTIER_SIZE shares the frontier prefix, so a host literally named "size" would collide with it.
object RedisKeys {
    const val VISITED = "visited:urls"
    const val FRONTIER_PREFIX = "crawler:frontier:"
    const val FRONTIER_SIZE = "crawler:frontier:size"
    const val DOMAINS_READY = "crawler:domains:ready"
    const val DOMAINS_HOLDER = "crawler:domains:holder"
    const val ALLOWED_HOSTS = "crawler:allowed_hosts"
    const val CLAIMED = "crawler:claimed"
    const val LEGACY_QUEUE = "crawler:queue"
    const val PROCESSING_PREFIX = "crawler:processing:"
    const val PROCESSING_PATTERN = "$PROCESSING_PREFIX*"
    const val ATTEMPTS = "crawler:attempts"
    const val DEAD = "crawler:dead"

    fun frontier(host: String) = "$FRONTIER_PREFIX$host"

    // Processing-list entry. A tab never appears in a normalised URL or host, so it is a safe separator.
    fun payload(host: String, url: String) = "$host\t$url"

    // workerId is "<instanceId>:<n>", so the key is "crawler:processing:<instanceId>:<n>".
    fun processing(workerId: String) = "$PROCESSING_PREFIX$workerId"
    fun alive(instanceId: String) = "instance:$instanceId:alive"

    // Inverse of processing(): drops the prefix and the trailing ":<n>" worker number.
    fun instanceIdOf(processingKey: String): String? {
        if (!processingKey.startsWith(PROCESSING_PREFIX)) return null
        val workerId = processingKey.removePrefix(PROCESSING_PREFIX)
        return workerId.substringBeforeLast(':', missingDelimiterValue = "").ifEmpty { null }
    }
}

// host/port default to localhost:6379; the API and the crawler pass the values from REDIS_HOST / REDIS_PORT.
// The crawler sizes maxTotal above its worker count so the heartbeat never waits for a connection.
// With a registry, the pool and every frontier script are measured (see RedisMetrics).
class RedisClient(host: String = "localhost", port: Int = 6379, maxTotal: Int = 32, registry: MeterRegistry? = null){
    private val pool = JedisPool(
        JedisPoolConfig().apply {
            this.maxTotal = maxTotal
            maxIdle = 16
            minIdle = 4
            testOnBorrow = true
        },
        host, port
    )

    private val metrics = registry?.let { RedisMetrics(it, { pool.numActive }, { pool.numIdle }, { pool.numWaiters }) }

    private fun <T> timed(script: RedisMetrics.Script, block: () -> T): T =
        if (metrics == null) block() else metrics.time(script, block)

    suspend fun markVisitedIfNew(url:String):Boolean=withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.sadd(RedisKeys.VISITED,url)==1L

        }
    }
    suspend fun VisitedSize():Long=withContext(Dispatchers.IO){

        pool.resource.use {jedis->
            jedis.scard(RedisKeys.VISITED)

        }
    }

    suspend fun cacheRobotsTxt(domain:String, policy: RobotPolicy?, ttl:Long=86400)=withContext(Dispatchers.IO){

        val content = Json.encodeToString(policy)
        pool.resource.use { jedis ->
            jedis.setex("robots:$domain",ttl,content)
        }
    }

    // null = cache miss. A hit may still carry a null policy: the last fetch failed and is cached briefly.
    suspend fun getCachedRobots(domain: String): CachedRobots? = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            val key = "robots:$domain"
            val content = jedis.get(key) ?: return@use null
            CachedRobots(Json.decodeFromString<RobotPolicy?>(content), jedis.pttl(key).coerceAtLeast(0))
        }
    }

    fun delete(key:String){
        pool.resource.use{jedis->
            jedis.del(key)
        }
    }

    // ---- Per-host frontier (scripts and their atomicity: see FrontierScripts) ----

    // New links / seeds. Chunked so one script never blocks Redis for long; each pair is independent anyway.
    suspend fun enqueue(urls: List<NormalizedUrl>): EnqueueResult = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            val statuses = urls.chunked(500).flatMap { chunk ->
                val args = chunk.flatMap { listOf(it.host, it.url) }
                (jedis.run(FrontierScripts.ENQUEUE, emptyList(), args) as List<*>).map {
                    when (it as Long) {
                        1L -> EnqueueStatus.NEW
                        0L -> EnqueueStatus.DUPLICATE
                        else -> EnqueueStatus.OUT_OF_SCOPE
                    }
                }
            }
            EnqueueResult(statuses)
        }
    }

    // Seeds define the crawl scope: their hosts are allowed first, then they are enqueued like links.
    suspend fun seed(urls: List<NormalizedUrl>): EnqueueResult {
        if (urls.isEmpty()) return EnqueueResult(emptyList())
        withContext(Dispatchers.IO) {
            pool.resource.use { jedis -> jedis.sadd(RedisKeys.ALLOWED_HOSTS, *urls.map { it.host }.distinct().toTypedArray()) }
        }
        return enqueue(urls)
    }

    suspend fun claim(workerId: String, processingKey: String, holdMs: Long, maxPages: Int): Claim =
        withContext(Dispatchers.IO) {
            pool.resource.use { jedis ->
                val reply = jedis.run(FrontierScripts.CLAIM, listOf(processingKey),
                    listOf(workerId, holdMs.toString(), maxPages.toString())) as List<*>
                when (reply[0]) {
                    "URL" -> Claim.Url(reply[1] as String, reply[2] as String, (reply[3] as String).toDouble().toLong())
                    "WAIT" -> Claim.Wait((reply[1] as String).toDouble().toLong())
                    "EMPTY" -> Claim.Empty
                    else -> Claim.Cap
                }
            }
        }

    // false = this worker no longer holds the host (its hold expired), so nothing changed.
    suspend fun release(host: String, workerId: String, delayMs: Long): Boolean = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.run(FrontierScripts.RELEASE, emptyList(), listOf(host, workerId, delayMs.toString())) == 1L
        }
    }

    // Completion: the URL leaves the processing list and its crash counter is cleared.
    suspend fun ackUrl(processingKey: String, host: String, url: String) = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            timed(RedisMetrics.Script.ACK) {
                jedis.multi().use { tx ->
                    tx.lrem(processingKey, 1, RedisKeys.payload(host, url))
                    tx.hdel(RedisKeys.ATTEMPTS, url)
                    tx.exec()
                }
            }
        }
    }

    // A live worker failed on this URL: back to its host frontier (or DEAD), counting the attempt.
    suspend fun retryFailed(processingKey: String, host: String, url: String, maxAttempts: Int): RequeueResult =
        withContext(Dispatchers.IO) {
            pool.resource.use { jedis ->
                toRequeueResult(jedis.run(FrontierScripts.RETRY, listOf(processingKey),
                    listOf(RedisKeys.payload(host, url), maxAttempts.toString())))
            }
        }

    // Reaper / crashed-worker startup: one URL out of the processing list, counting the attempt. null = list empty.
    suspend fun reapOne(processingKey: String, maxAttempts: Int): RequeueResult? = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            toRequeueResult(jedis.run(FrontierScripts.REAP, listOf(processingKey), listOf(maxAttempts.toString())))
                .takeUnless { it == RequeueResult.NOT_FOUND }
        }
    }

    // Graceful shutdown: give everything back without counting attempts (not the URL's fault).
    suspend fun drainProcessing(processingKey: String): Int = withContext(Dispatchers.IO) {
        pool.resource.use { jedis -> (jedis.run(FrontierScripts.DRAIN, listOf(processingKey), emptyList()) as Long).toInt() }
    }

    // Moves every entry of the pre-frontier crawler:queue into its host frontier, one compare-and-move per URL:
    // read the tail, normalise it here (Lua can't), and let MIGRATE_ONE pop it only if it is still the tail.
    // Accepts bare URLs and "host\turl" payloads (the host is re-derived from the URL). Malformed entries go to
    // DEAD in the same atomic step, so they can never block the tail. Safe to run from several instances at once.
    suspend fun migrateLegacyQueue(): MigrationResult = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            var moved = 0
            var dead = 0
            while (true) {
                val tail = jedis.lindex(RedisKeys.LEGACY_QUEUE, -1) ?: break
                val target = normalizeUrl(tail.substringAfter('\t'))
                val args = listOf(tail, target?.host ?: "", target?.url ?: "")
                when (jedis.run(FrontierScripts.MIGRATE_ONE, emptyList(), args) as Long) {
                    1L -> moved++
                    2L -> { dead++; log.warn("Malformed legacy queue entry moved to ${RedisKeys.DEAD}: ${tail.take(200)}") }
                    // 0: the tail changed under us (another migrator); read it again
                }
            }
            MigrationResult(moved, dead)
        }
    }

    suspend fun heartbeat(instanceId: String, ttlMs: Long) = withContext(Dispatchers.IO) {
        pool.resource.use { jedis -> jedis.set(RedisKeys.alive(instanceId), "1", SetParams().px(ttlMs)) }
    }

    suspend fun isAlive(instanceId: String): Boolean = withContext(Dispatchers.IO) {
        pool.resource.use { jedis -> jedis.exists(RedisKeys.alive(instanceId)) }
    }

    suspend fun clearHeartbeat(instanceId: String) = withContext(Dispatchers.IO) {
        pool.resource.use { jedis -> jedis.del(RedisKeys.alive(instanceId)) }
    }

    // SCAN, never KEYS: does not block Redis however many keys there are. Empty lists don't exist in Redis,
    // so every key returned has at least one URL (unless it was drained meanwhile).
    suspend fun scanProcessingKeys(): List<String> = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            val params = ScanParams().match(RedisKeys.PROCESSING_PATTERN).count(100)
            val keys = mutableSetOf<String>()
            var cursor = ScanParams.SCAN_POINTER_START
            do {
                val page = jedis.scan(cursor, params)
                keys += page.result
                cursor = page.cursor
            } while (cursor != ScanParams.SCAN_POINTER_START)
            keys.toList()                    // SCAN may return a key twice; the set dedups
        }
    }

    // ---- Stats (GET /api/v1/stats). Not O(1) like the gauges below: SCANs and per-host reads, on request only. ----

    suspend fun frontierSnapshot(): FrontierSnapshot = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.pipelined().use { pipe ->
                val size = pipe.get(RedisKeys.FRONTIER_SIZE)
                val visited = pipe.scard(RedisKeys.VISITED)
                val tracked = pipe.zcard(RedisKeys.DOMAINS_READY)
                val held = pipe.hlen(RedisKeys.DOMAINS_HOLDER)
                val claimed = pipe.get(RedisKeys.CLAIMED)
                val dead = pipe.llen(RedisKeys.DEAD)
                pipe.sync()
                FrontierSnapshot(
                    frontierSize = size.get()?.toLong() ?: 0L,
                    visitedUrls = visited.get(),
                    hostsTracked = tracked.get(),
                    hostsHeld = held.get(),
                    claimed = claimed.get()?.toLong() ?: 0L,
                    deadLettered = dead.get(),
                )
            }
        }
    }

    // URLs in every instance's processing lists: one SCAN pass, then one pipelined LLEN round trip.
    suspend fun inflightTotal(): Long {
        val keys = scanProcessingKeys()
        return if (keys.isEmpty()) 0L else withContext(Dispatchers.IO) { processingLength(keys) }
    }

    // Instances with a live heartbeat (SCAN instance:*:alive).
    suspend fun liveInstances(): Int = withContext(Dispatchers.IO) {
        pool.resource.use { jedis -> scanCount(jedis, RedisKeys.alive("*")) }
    }

    // The `limit` hosts with the most queued URLs: ZRANGE of the tracked hosts, then one pipelined LLEN per host.
    // Above maxHosts tracked hosts that would be too many reads per request, so it reports truncated instead.
    suspend fun topHosts(limit: Int = 10, maxHosts: Long = 1_000): TopHosts = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            if (jedis.zcard(RedisKeys.DOMAINS_READY) > maxHosts) return@use TopHosts(emptyList(), truncated = true)
            val hosts = jedis.zrange(RedisKeys.DOMAINS_READY, 0, -1)
            val queued = jedis.pipelined().use { pipe ->
                val lengths = hosts.map { it to pipe.llen(RedisKeys.frontier(it)) }
                pipe.sync()
                lengths.map { (host, len) -> HostQueue(host, len.get()) }
            }
            TopHosts(queued.filter { it.queued > 0 }.sortedByDescending { it.queued }.take(limit), truncated = false)
        }
    }

    private fun scanCount(jedis: Jedis, pattern: String): Int {
        val params = ScanParams().match(pattern).count(100)
        val keys = mutableSetOf<String>()
        var cursor = ScanParams.SCAN_POINTER_START
        do {
            val page = jedis.scan(cursor, params)
            keys += page.result
            cursor = page.cursor
        } while (cursor != ScanParams.SCAN_POINTER_START)
        return keys.size                      // SCAN may return a key twice; the set dedups
    }

    // ---- Gauges (called synchronously by Micrometer) ----

    // Sum of LLEN over the given processing lists, in one round trip.
    fun processingLength(keys: List<String>): Long =
        pool.resource.use { jedis ->
            jedis.pipelined().use { pipe ->
                val lengths = keys.map { pipe.llen(it) }
                pipe.sync()
                lengths.sumOf { it.get() }
            }
        }

    fun frontierSize(): Long = pool.resource.use { jedis -> jedis.get(RedisKeys.FRONTIER_SIZE)?.toLong() ?: 0L }
    fun domainsTracked(): Long = pool.resource.use { jedis -> jedis.zcard(RedisKeys.DOMAINS_READY) }
    fun domainsHeld(): Long = pool.resource.use { jedis -> jedis.hlen(RedisKeys.DOMAINS_HOLDER) }
    fun deadSize(): Long = pool.resource.use { jedis -> jedis.llen(RedisKeys.DEAD) }
    fun claimedCount(): Long = pool.resource.use { jedis -> jedis.get(RedisKeys.CLAIMED)?.toLong() ?: 0L }

    fun close() = pool.close()

    // SCRIPT LOAD once per script, then EVALSHA. If Redis lost its script cache (restart, SCRIPT FLUSH), the
    // EVALSHA fails with NOSCRIPT and EVAL runs the source instead (which also caches it again).
    private val loadedScripts = ConcurrentHashMap.newKeySet<String>()

    private fun Jedis.run(script: LuaScript, keys: List<String>, args: List<String>): Any? {
        if (script.sha !in loadedScripts) {
            scriptLoad(script.source)
            loadedScripts += script.sha
        }
        return timed(script.name) {
            try {
                evalsha(script.sha, keys, args)
            } catch (e: JedisNoScriptException) {
                eval(script.source, keys, args)
            }
        }
    }

    private fun toRequeueResult(reply: Any?) = when (reply as Long) {
        1L -> RequeueResult.REQUEUED
        2L -> RequeueResult.DEAD_LETTERED
        else -> RequeueResult.NOT_FOUND
    }
}
