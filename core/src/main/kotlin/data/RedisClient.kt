package org.example.data

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import redis.clients.jedis.JedisPool
import redis.clients.jedis.JedisPoolConfig
import redis.clients.jedis.args.ListDirection
import redis.clients.jedis.params.ScanParams
import redis.clients.jedis.params.SetParams
import org.example.data.RobotPolicy
import org.example.data.RobotTXTparser
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlin.math.exp

// Redis key names shared by the crawler and the API. The API pushes seeds into QUEUE, so both
// processes must use these constants rather than their own literals.
//
// Reliable queue layout (at-least-once):
//   QUEUE                      producers LPUSH, workers BLMOVE RIGHT -> LEFT into their processing list
//   processing(workerId)       the (at most one) URL a worker is handling; removed only on completion
//   alive(instanceId)          heartbeat with a TTL; when it expires the instance's processing lists are reaped
//   ATTEMPTS                   hash url -> how many times it was recovered after a crash/failure
//   DEAD                       URLs that were recovered more than MAX_ATTEMPTS times (poison URLs)
object RedisKeys {
    const val QUEUE = "crawler:queue"
    const val VISITED = "visited:urls"
    const val PROCESSING_PREFIX = "crawler:processing:"
    const val PROCESSING_PATTERN = "$PROCESSING_PREFIX*"
    const val ATTEMPTS = "crawler:attempts"
    const val DEAD = "crawler:dead"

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

// What happened to a URL that was moved out of a processing list after a failure or crash.
enum class RequeueResult { REQUEUED, DEAD_LETTERED, NOT_FOUND }

// host/port default to localhost:6379; the API and the crawler pass the values from REDIS_HOST / REDIS_PORT.
// maxTotal must exceed the number of crawler workers: each one holds a connection while blocked in BLMOVE,
// and the heartbeat must never wait behind them or the instance would look dead.
class RedisClient(host: String = "localhost", port: Int = 6379, maxTotal: Int = 32){
    private val pool = JedisPool(
        JedisPoolConfig().apply {
            this.maxTotal = maxTotal
            maxIdle = 16
            minIdle = 4
            testOnBorrow = true
        },
        host, port
    )

    suspend fun pushUrl(queueKey:String,url: String)=withContext(Dispatchers.IO){

        pool.resource.use{jedis->
            jedis.lpush(queueKey,url)

        }
    }

    suspend fun popUrlBlocking(queueKey:String,timeout:Int=0):String?=withContext(Dispatchers.IO){
            pool.resource.use{jedis->
                jedis.brpop(timeout.toDouble(),queueKey)?.value
            }

    }

    suspend fun markVisitedIfNew(url:String):Boolean=withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.sadd("visited:urls",url)==1L

        }
    }
    suspend fun VisitedSize():Long=withContext(Dispatchers.IO){

        pool.resource.use {jedis->
            jedis.scard("visited:urls")

        }
    }

    // Number of URLs currently waiting in the crawl queue (LLEN).
    suspend fun queueSize(queueKey: String): Long = withContext(Dispatchers.IO) {
        pool.resource.use { jedis -> jedis.llen(queueKey) }
    }

    suspend fun cacheRobotsTxt(domain:String, policy: RobotPolicy?, ttl:Long=86400)=withContext(Dispatchers.IO){

        val content = Json.encodeToString(policy)
        pool.resource.use { jedis ->
            jedis.setex("robots:$domain",ttl,content)
        }
    }

    suspend fun getCachedRobotsTxt(domain:String): RobotPolicy?=withContext(Dispatchers.IO){
        pool.resource.use{jedis ->
            // Cache miss -> jedis returns null; return null so the caller fetches robots.txt.
            // (A cached "null" string, stored after a failed fetch, still decodes to null.)
            jedis.get("robots:$domain")?.let { Json.decodeFromString<RobotPolicy?>(it) }
        }

    }

    suspend fun isDomainAvailable(domain:String,delayMs: Long): Boolean=withContext(Dispatchers.IO){
        if(delayMs<=0){
            return@withContext true
        }
        pool.resource.use { jedis ->
            val key = "ratelimit:$domain"
            val now = System.currentTimeMillis()

            val expire = now+delayMs
            val result = jedis.set(key, expire.toString(),redis.clients.jedis.params.SetParams().nx().px(delayMs))

            result!=null
        }
    }

    fun delete(key:String){
        pool.resource.use{jedis->
            jedis.del(key)
        }
    }
    fun queueLength(queueKey: String):Long =
        pool.resource.use{jedis->
            jedis.llen(queueKey)
        }

    // ---- Reliable queue ----

    // Atomically moves the oldest URL from the queue into the worker's processing list (BLMOVE RIGHT LEFT,
    // matching the LPUSH producers), so a URL is always in Redis even while a worker handles it.
    suspend fun takeUrl(queueKey: String, processingKey: String, timeout: Int): String? = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.blmove(queueKey, processingKey, ListDirection.RIGHT, ListDirection.LEFT, timeout.toDouble())
        }
    }

    // Completion: the URL leaves the processing list. clearAttempts is false when the URL was only
    // requeued (rate limit) and its crash counter must survive.
    suspend fun ackUrl(processingKey: String, url: String, clearAttempts: Boolean) = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.multi().use { tx ->
                tx.lrem(processingKey, 1, url)
                if (clearAttempts) tx.hdel(RedisKeys.ATTEMPTS, url)
                tx.exec()
            }
        }
    }

    // Domain is rate-limited: put the URL back at the end of the queue and release it in one transaction,
    // so it is never in neither list.
    suspend fun requeueRateLimited(queueKey: String, processingKey: String, url: String) = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.multi().use { tx ->
                tx.lpush(queueKey, url)
                tx.lrem(processingKey, 1, url)
                tx.exec()
            }
        }
    }

    // A worker failed on this URL with an unexpected exception: move it back (or to DEAD) and count the attempt.
    // Does nothing if the URL is no longer in the processing list, so it can never create a duplicate.
    suspend fun retryFailed(queueKey: String, processingKey: String, url: String, maxAttempts: Int): RequeueResult =
        withContext(Dispatchers.IO) {
            pool.resource.use { jedis ->
                val keys = listOf(processingKey, queueKey, RedisKeys.ATTEMPTS, RedisKeys.DEAD)
                toRequeueResult(jedis.eval(RETRY_SCRIPT, keys, listOf(maxAttempts.toString(), url)))
            }
        }

    // Reaper step: moves one URL out of a dead instance's processing list (or to DEAD), counting the attempt.
    // Atomic per element, so several reapers can drain the same list concurrently without a lock.
    // Returns null once the list is empty.
    suspend fun reapOne(queueKey: String, processingKey: String, maxAttempts: Int): RequeueResult? =
        withContext(Dispatchers.IO) {
            pool.resource.use { jedis ->
                val keys = listOf(processingKey, queueKey, RedisKeys.ATTEMPTS, RedisKeys.DEAD)
                toRequeueResult(jedis.eval(REAP_SCRIPT, keys, listOf(maxAttempts.toString())))
                    .takeUnless { it == RequeueResult.NOT_FOUND }
            }
        }

    // Graceful shutdown / worker startup: give everything back without counting attempts (not the URL's fault).
    suspend fun drainProcessing(queueKey: String, processingKey: String): Int = withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            var moved = 0
            while (jedis.lmove(processingKey, queueKey, ListDirection.RIGHT, ListDirection.LEFT) != null) moved++
            moved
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

    // Sum of LLEN over the given processing lists, in one round trip (used by the in-flight gauge).
    fun processingLength(keys: List<String>): Long =
        pool.resource.use { jedis ->
            jedis.pipelined().use { pipe ->
                val lengths = keys.map { pipe.llen(it) }
                pipe.sync()
                lengths.sumOf { it.get() }
            }
        }

    fun close() = pool.close()

    private companion object {
        // KEYS: 1 processing, 2 queue, 3 attempts, 4 dead. ARGV: 1 maxAttempts.
        // Returns 1 = requeued, 2 = dead-lettered.
        const val REQUEUE_OR_DEAD = """
            local n = redis.call('HINCRBY', KEYS[3], url, 1)
            if n > tonumber(ARGV[1]) then
                redis.call('LPUSH', KEYS[4], url)
                return 2
            end
            redis.call('LPUSH', KEYS[2], url)
            return 1
        """

        // ARGV[2] = url. Only acts if the URL was really in the processing list (returns 0 otherwise).
        const val RETRY_SCRIPT = """
            local url = ARGV[2]
            if redis.call('LREM', KEYS[1], 1, url) == 0 then return 0 end
        """ + REQUEUE_OR_DEAD

        // Pops one URL from the processing list (returns 0 when it is empty).
        const val REAP_SCRIPT = """
            local url = redis.call('RPOP', KEYS[1])
            if not url then return 0 end
        """ + REQUEUE_OR_DEAD

        fun toRequeueResult(reply: Any?) = when (reply as Long) {
            1L -> RequeueResult.REQUEUED
            2L -> RequeueResult.DEAD_LETTERED
            else -> RequeueResult.NOT_FOUND
        }
    }



}