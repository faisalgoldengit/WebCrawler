package org.example.data

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.containers.GenericContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import redis.clients.jedis.JedisPooled
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

// Redis-level tests for the per-host frontier Lua scripts (ENQUEUE, CLAIM, RELEASE, RETRY, REAP, DRAIN, MIGRATE).
@Testcontainers
class FrontierScriptsTest {

    companion object {
        @Container @JvmStatic
        val redisContainer = GenericContainer<Nothing>("redis:7-alpine").apply { withExposedPorts(6379) }

        lateinit var redis: RedisClient
        lateinit var raw: JedisPooled          // direct access for assertions

        @BeforeAll @JvmStatic
        fun connect() {
            redis = RedisClient(redisContainer.host, redisContainer.getMappedPort(6379))
            raw = JedisPooled(redisContainer.host, redisContainer.getMappedPort(6379))
        }

        @AfterAll @JvmStatic
        fun close() {
            redis.close()
            raw.close()
        }
    }

    private val w1 = "host-1:0"
    private val w2 = "host-1:1"
    private val p1 = RedisKeys.processing(w1)
    private val p2 = RedisKeys.processing(w2)

    private fun n(url: String) = normalizeUrl(url)!!
    private fun frontier(host: String) = raw.lrange(RedisKeys.frontier(host), 0, -1)
    private fun score(host: String) = raw.zscore(RedisKeys.DOMAINS_READY, host)
    private fun redisNowMs() =
        raw.eval("local t = redis.call('TIME') return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)") as Long

    @BeforeTest
    fun flush() { raw.flushAll() }

    // ---------- ENQUEUE ----------

    @Test
    fun `enqueue counts new, duplicate and out-of-scope urls`() = runBlocking {
        raw.sadd(RedisKeys.ALLOWED_HOSTS, "a.com")

        val result = redis.enqueue(listOf(n("https://a.com/1"), n("https://a.com/1"), n("https://a.com/2"), n("https://b.com/x")))

        assertEquals(
            listOf(EnqueueStatus.NEW, EnqueueStatus.DUPLICATE, EnqueueStatus.NEW, EnqueueStatus.OUT_OF_SCOPE),
            result.statuses,
        )
        assertEquals(Triple(2, 1, 1), Triple(result.new, result.duplicate, result.outOfScope))
        assertEquals(listOf("https://a.com/2", "https://a.com/1"), frontier("a.com"))   // LPUSH: oldest at the tail
        assertEquals("2", raw.get(RedisKeys.FRONTIER_SIZE))
        assertTrue(score("a.com") != null)
        assertFalse(raw.sismember(RedisKeys.VISITED, "https://b.com/x"))                // out of scope is not visited
        assertTrue(raw.sismember(RedisKeys.VISITED, "https://a.com/1"))
    }

    @Test
    fun `seed adds hosts to the allowed set before enqueueing`() = runBlocking {
        assertEquals(listOf(EnqueueStatus.NEW), redis.seed(listOf(n("https://a.com/"))).statuses)
        assertEquals(listOf(EnqueueStatus.DUPLICATE), redis.seed(listOf(n("https://a.com/"))).statuses)
        assertTrue(raw.sismember(RedisKeys.ALLOWED_HOSTS, "a.com"))
    }

    @Test
    fun `enqueue on a held or cooling host keeps its score, so it is not claimable early`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1")))
        assertIs<Claim.Url>(redis.claim(w1, p1, holdMs = 60_000, maxPages = 100))
        val heldScore = score("a.com")

        redis.enqueue(listOf(n("https://a.com/2")))               // a link to the held host
        assertEquals(heldScore, score("a.com"))
        assertIs<Claim.Wait>(redis.claim(w2, p2, holdMs = 60_000, maxPages = 100))

        redis.release("a.com", w1, delayMs = 5_000)
        val coolingScore = score("a.com")
        redis.enqueue(listOf(n("https://a.com/3")))
        assertEquals(coolingScore, score("a.com"))
        assertIs<Claim.Wait>(redis.claim(w2, p2, holdMs = 60_000, maxPages = 100))
    }

    // ---------- CLAIM ----------

    @Test
    fun `claim is FIFO within a host`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1"), n("https://a.com/2"), n("https://a.com/3")))

        val urls = (1..3).map { (redis.claim("w:$it", RedisKeys.processing("w:$it"), holdMs = 0, maxPages = 100) as Claim.Url).url }

        assertEquals(listOf("https://a.com/1", "https://a.com/2", "https://a.com/3"), urls)
    }

    @Test
    fun `claim takes the lowest score first and records the hold`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1"), n("https://b.com/1")))
        raw.zadd(RedisKeys.DOMAINS_READY, 200.0, "a.com")
        raw.zadd(RedisKeys.DOMAINS_READY, 100.0, "b.com")

        val claim = redis.claim(w1, p1, holdMs = 60_000, maxPages = 100)

        assertEquals(Claim.Url("b.com", "https://b.com/1"), claim)
        assertEquals(listOf(RedisKeys.payload("b.com", "https://b.com/1")), raw.lrange(p1, 0, -1))
        assertEquals(w1, raw.hget(RedisKeys.DOMAINS_HOLDER, "b.com"))
        assertTrue(score("b.com")!! >= redisNowMs() + 59_000)
        assertEquals("1", raw.get(RedisKeys.CLAIMED))
        assertEquals("1", raw.get(RedisKeys.FRONTIER_SIZE))
        assertEquals(Claim.Url("a.com", "https://a.com/1"), redis.claim(w2, p2, holdMs = 60_000, maxPages = 100))
    }

    @Test
    fun `claim reports how long the host had been ready`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1")))
        raw.zadd(RedisKeys.DOMAINS_READY, (redisNowMs() - 5_000).toDouble(), "a.com")   // ready 5 s ago

        val claim = redis.claim(w1, p1, holdMs = 60_000, maxPages = 100) as Claim.Url

        assertTrue(claim.lateMs in 5_000..6_000, "lateMs ${claim.lateMs}")
    }

    @Test
    fun `a held host is never claimed and wait reports the time left`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1"), n("https://a.com/2")))
        redis.claim(w1, p1, holdMs = 3_000, maxPages = 100)

        val wait = redis.claim(w2, p2, holdMs = 3_000, maxPages = 100)

        assertIs<Claim.Wait>(wait)
        assertTrue(wait.ms in 2_500..3_000, "wait was ${wait.ms}")
        assertEquals(0, raw.llen(p2))
    }

    @Test
    fun `a ready host with an empty frontier is removed`() = runBlocking {
        raw.zadd(RedisKeys.DOMAINS_READY, 0.0, "ghost.com")
        raw.hset(RedisKeys.DOMAINS_HOLDER, "ghost.com", "crashed-worker:0")

        assertEquals(Claim.Empty, redis.claim(w1, p1, holdMs = 60_000, maxPages = 100))
        assertNull(score("ghost.com"))
        assertNull(raw.hget(RedisKeys.DOMAINS_HOLDER, "ghost.com"))
    }

    @Test
    fun `claim on an empty frontier returns empty`() = runBlocking {
        assertEquals(Claim.Empty, redis.claim(w1, p1, holdMs = 60_000, maxPages = 100))
    }

    @Test
    fun `cap stops exactly at maxPages with 20 concurrent claimers`() = runBlocking {
        redis.seed((0 until 50).flatMap { h -> listOf(n("https://h$h.com/1"), n("https://h$h.com/2")) })
        val claimed = AtomicInteger()

        (0 until 20).map { w ->
            async(Dispatchers.IO) {
                while (true) {
                    when (redis.claim("w:$w", RedisKeys.processing("w:$w"), holdMs = 60_000, maxPages = 30)) {
                        is Claim.Url -> claimed.incrementAndGet()
                        else -> break
                    }
                }
            }
        }.awaitAll()

        assertEquals(30, claimed.get())
        assertEquals("30", raw.get(RedisKeys.CLAIMED))
        assertEquals(Claim.Cap, redis.claim(w1, p1, holdMs = 60_000, maxPages = 30))
    }

    @Test
    fun `claim still works after the script cache is flushed`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1")))
        raw.scriptFlush()                                        // EVALSHA -> NOSCRIPT -> EVAL fallback

        assertEquals(Claim.Url("a.com", "https://a.com/1"), redis.claim(w1, p1, holdMs = 0, maxPages = 100))
    }

    // ---------- RELEASE ----------

    @Test
    fun `release from a worker that is not the holder is ignored`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1")))
        redis.claim(w1, p1, holdMs = 60_000, maxPages = 100)
        val heldScore = score("a.com")

        assertFalse(redis.release("a.com", w2, delayMs = 0))
        assertEquals(heldScore, score("a.com"))
        assertEquals(w1, raw.hget(RedisKeys.DOMAINS_HOLDER, "a.com"))
    }

    @Test
    fun `release keeps an empty host until its cooldown passes, then claim removes it`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1")))
        redis.claim(w1, p1, holdMs = 60_000, maxPages = 100)

        assertTrue(redis.release("a.com", w1, delayMs = 300))
        assertNull(raw.hget(RedisKeys.DOMAINS_HOLDER, "a.com"))
        assertTrue(score("a.com") != null)                       // empty, but cooling down: still tracked
        assertIs<Claim.Wait>(redis.claim(w2, p2, holdMs = 60_000, maxPages = 100))

        delay(400)
        assertEquals(Claim.Empty, redis.claim(w2, p2, holdMs = 60_000, maxPages = 100))
        assertNull(score("a.com"))
    }

    // ---------- ACK / RETRY / REAP / DRAIN ----------

    @Test
    fun `ack removes the payload and clears attempts`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1")))
        redis.claim(w1, p1, holdMs = 0, maxPages = 100)
        raw.hset(RedisKeys.ATTEMPTS, "https://a.com/1", "2")

        redis.ackUrl(p1, "a.com", "https://a.com/1")

        assertEquals(0, raw.llen(p1))
        assertNull(raw.hget(RedisKeys.ATTEMPTS, "https://a.com/1"))
    }

    @Test
    fun `retry puts the url back in its host frontier and counts the attempt`() = runBlocking {
        redis.seed(listOf(n("https://a.com/1")))
        redis.claim(w1, p1, holdMs = 0, maxPages = 100)
        raw.zrem(RedisKeys.DOMAINS_READY, "a.com")              // as if CLAIM had dropped the empty host

        assertEquals(RequeueResult.REQUEUED, redis.retryFailed(p1, "a.com", "https://a.com/1", maxAttempts = 3))
        assertEquals(listOf("https://a.com/1"), frontier("a.com"))
        assertTrue(score("a.com") != null)
        assertEquals(0, raw.llen(p1))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "https://a.com/1"))
        assertEquals("1", raw.get(RedisKeys.FRONTIER_SIZE))

        // Already gone from the processing list: nothing happens, no duplicate.
        assertEquals(RequeueResult.NOT_FOUND, redis.retryFailed(p1, "a.com", "https://a.com/1", maxAttempts = 3))
        assertEquals(1, frontier("a.com").size)
    }

    @Test
    fun `reap puts the url back in its host frontier and counts the attempt`() = runBlocking {
        raw.lpush(p1, RedisKeys.payload("a.com", "https://a.com/1"))

        assertEquals(RequeueResult.REQUEUED, redis.reapOne(p1, maxAttempts = 3))
        assertNull(redis.reapOne(p1, maxAttempts = 3))
        assertEquals(listOf("https://a.com/1"), frontier("a.com"))
        assertTrue(score("a.com") != null)
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "https://a.com/1"))
    }

    @Test
    fun `reap dead-letters after maxAttempts`() = runBlocking {
        raw.hset(RedisKeys.ATTEMPTS, "https://a.com/1", "3")
        raw.lpush(p1, RedisKeys.payload("a.com", "https://a.com/1"))

        assertEquals(RequeueResult.DEAD_LETTERED, redis.reapOne(p1, maxAttempts = 3))
        assertEquals(listOf("https://a.com/1"), raw.lrange(RedisKeys.DEAD, 0, -1))
        assertEquals(emptyList(), frontier("a.com"))
    }

    @Test
    fun `drain puts the url back without counting attempts`() = runBlocking {
        raw.lpush(p1, RedisKeys.payload("a.com", "https://a.com/1"))

        assertEquals(1, redis.drainProcessing(p1))
        assertEquals(listOf("https://a.com/1"), frontier("a.com"))
        assertTrue(score("a.com") != null)
        assertEquals(0, raw.hlen(RedisKeys.ATTEMPTS))
    }

    @Test
    fun `tab-less legacy payloads go to the legacy queue`() = runBlocking {
        raw.lpush(p1, "https://a.com/old")

        assertEquals(RequeueResult.REQUEUED, redis.reapOne(p1, maxAttempts = 3))
        assertEquals(listOf("https://a.com/old"), raw.lrange(RedisKeys.LEGACY_QUEUE, 0, -1))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "https://a.com/old"))
    }

    // ---------- Legacy migration ----------

    @Test
    fun `migration moves bare and host-prefixed legacy entries into the right frontiers`() = runBlocking {
        raw.lpush(RedisKeys.LEGACY_QUEUE, "https://A.com/x#frag", "stale.host\thttps://b.com/y", "not a url")

        assertEquals(MigrationResult(moved = 2, dead = 1), redis.migrateLegacyQueue())
        assertEquals(listOf("https://a.com/x"), frontier("a.com"))
        assertEquals(listOf("https://b.com/y"), frontier("b.com"))          // host re-derived from the url
        assertEquals(setOf("a.com", "b.com"), raw.smembers(RedisKeys.ALLOWED_HOSTS))
        assertEquals(listOf("not a url"), raw.lrange(RedisKeys.DEAD, 0, -1))
        assertEquals(0, raw.llen(RedisKeys.LEGACY_QUEUE))
        assertEquals("2", raw.get(RedisKeys.FRONTIER_SIZE))
    }

    @Test
    fun `two concurrent migrations move every url exactly once`() = runBlocking {
        val urls = (0 until 500).map { "https://h${it % 5}.com/$it" }
        raw.lpush(RedisKeys.LEGACY_QUEUE, *urls.toTypedArray())

        val results = (1..2).map { async(Dispatchers.IO) { redis.migrateLegacyQueue() } }.awaitAll()

        assertEquals(500, results.sumOf { it.moved })
        val migrated = (0 until 5).flatMap { frontier("h$it.com") }
        assertEquals(500, migrated.size)
        assertEquals(urls.toSet(), migrated.toSet())
        assertEquals("500", raw.get(RedisKeys.FRONTIER_SIZE))
    }

    // ---------- Heartbeat / scan (unchanged behaviour) ----------

    @Test
    fun `heartbeat sets an expiring alive key that clearHeartbeat removes`() = runBlocking {
        assertFalse(redis.isAlive("host-1"))
        redis.heartbeat("host-1", ttlMs = 30_000)
        assertTrue(redis.isAlive("host-1"))
        redis.clearHeartbeat("host-1")
        assertFalse(redis.isAlive("host-1"))
    }

    @Test
    fun `scan finds processing lists and gauges read the frontier state`() = runBlocking {
        raw.lpush(p1, "a")
        raw.lpush(p2, "b")
        redis.seed(listOf(n("https://a.com/1"), n("https://b.com/1")))
        redis.claim(w1, RedisKeys.processing("x:0"), holdMs = 60_000, maxPages = 100)

        assertEquals(setOf(p1, p2, RedisKeys.processing("x:0")), redis.scanProcessingKeys().toSet())
        assertEquals(2, redis.processingLength(listOf(p1, p2, RedisKeys.processing("host-1:9"))))
        assertEquals(1, redis.frontierSize())
        assertEquals(2, redis.domainsTracked())
        assertEquals(1, redis.domainsHeld())
    }

    @Test
    fun `instance id is parsed out of a processing key`() {
        assertEquals("host-1", RedisKeys.instanceIdOf(RedisKeys.processing("host-1:7")))
        assertNull(RedisKeys.instanceIdOf("crawler:queue"))
    }
}
