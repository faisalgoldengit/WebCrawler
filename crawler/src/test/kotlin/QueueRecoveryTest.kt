package org.example

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import redis.clients.jedis.JedisPooled
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

// Reaper: recovers processing lists of instances without a heartbeat into their hosts' frontiers,
// then migrates anything that landed in the legacy crawler:queue.
@Testcontainers
class QueueRecoveryTest {

    companion object {
        @Container @JvmStatic
        val container = redisContainer()

        lateinit var redis: RedisClient
        lateinit var raw: JedisPooled

        @BeforeAll @JvmStatic
        fun connect() {
            redis = RedisClient(container.host, container.getMappedPort(6379))
            raw = JedisPooled(container.host, container.getMappedPort(6379))
        }

        @AfterAll @JvmStatic
        fun close() {
            redis.close()
            raw.close()
        }
    }

    @BeforeTest
    fun flush() { raw.flushAll() }

    private fun frontier(host: String) = raw.lrange(RedisKeys.frontier(host), 0, -1)

    @Test
    fun `processing lists of an instance without heartbeat go back to their host frontiers`() = runBlocking {
        raw.lpush(RedisKeys.processing("dead-host-1:0"), RedisKeys.payload("a.test", "https://a.test/1"))
        raw.lpush(RedisKeys.processing("dead-host-1:1"), RedisKeys.payload("b.test", "https://b.test/1"))

        val result = reapOnce(redis, maxAttempts = 3)

        assertEquals(ReapResult(requeued = 2, deadLettered = 0, deadInstances = 1), result)
        assertEquals(listOf("https://a.test/1"), frontier("a.test"))
        assertEquals(listOf("https://b.test/1"), frontier("b.test"))
        assertEquals(setOf("a.test", "b.test"), raw.zrange(RedisKeys.DOMAINS_READY, 0, -1).toSet())
        assertEquals(emptyList(), redis.scanProcessingKeys())
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "https://a.test/1"))
    }

    @Test
    fun `processing lists of an instance with a heartbeat are left alone`() = runBlocking {
        val key = RedisKeys.processing("live-host-1:0")
        redis.heartbeat("live-host-1", ttlMs = 30_000)
        raw.lpush(key, RedisKeys.payload("a.test", "https://a.test/1"))

        assertEquals(ReapResult(0, 0), reapOnce(redis, maxAttempts = 3))
        assertEquals(1, raw.llen(key))
        assertEquals(emptyList(), frontier("a.test"))
    }

    @Test
    fun `url that keeps crashing its instance ends up in the dead-letter list`() = runBlocking {
        val workerId = "crashy-host-1:0"
        val key = RedisKeys.processing(workerId)
        redis.seed(listOf(n("https://a.test/poison")))

        // Each round: a worker claims the URL, its process dies (no heartbeat), the reaper recovers it.
        repeat(3) {
            redis.claim(workerId, key, holdMs = 0, maxPages = 1_000)
            assertEquals(ReapResult(requeued = 1, deadLettered = 0, deadInstances = 1), reapOnce(redis, maxAttempts = 3))
        }
        redis.claim(workerId, key, holdMs = 0, maxPages = 1_000)
        assertEquals(ReapResult(requeued = 0, deadLettered = 1, deadInstances = 1), reapOnce(redis, maxAttempts = 3))

        assertEquals(listOf("https://a.test/poison"), raw.lrange(RedisKeys.DEAD, 0, -1))
        assertEquals(emptyList(), frontier("a.test"))
    }

    @Test
    fun `two reapers running at once move every url exactly once`() = runBlocking {
        val urls = (0 until 1_000).map { "https://h${it % 10}.test/$it" }
        urls.chunked(50).forEachIndexed { i, chunk ->
            raw.lpush(RedisKeys.processing("dead-host-$i:0"), *chunk.map { RedisKeys.payload(n(it).host, it) }.toTypedArray())
        }

        val results = (1..2).map { async(Dispatchers.IO) { reapOnce(redis, maxAttempts = 3) } }.awaitAll()

        assertEquals(1_000, results.sumOf { it.requeued })
        val queued = (0 until 10).flatMap { frontier("h$it.test") }
        assertEquals(1_000, queued.size)                       // no duplicates...
        assertEquals(urls.toSet(), queued.toSet())             // ...and nothing lost
        assertEquals("1000", raw.get(RedisKeys.FRONTIER_SIZE))
    }

    // ---------- legacy (pre-frontier) payloads ----------

    @Test
    fun `a bare legacy url in a dead instance's list reaches its frontier after one reaper pass`() = runBlocking {
        raw.lpush(RedisKeys.processing("old-host-1:0"), "https://legacy.test/page")

        val result = reapOnce(redis, maxAttempts = 3)

        assertEquals(1, result.requeued)
        assertEquals(1, result.legacyMigrated)
        assertEquals(listOf("https://legacy.test/page"), frontier("legacy.test"))
        assertTrue(raw.sismember(RedisKeys.ALLOWED_HOSTS, "legacy.test"))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "https://legacy.test/page"))
        assertEquals(0, raw.llen(RedisKeys.LEGACY_QUEUE))
    }

    @Test
    fun `a malformed legacy entry goes to the dead-letter list`() = runBlocking {
        raw.lpush(RedisKeys.LEGACY_QUEUE, "https://ok.test/1", "::not a url::")

        val result = reapOnce(redis, maxAttempts = 3)

        assertEquals(1, result.legacyMigrated)
        assertEquals(1, result.legacyDead)
        assertEquals(listOf("::not a url::"), raw.lrange(RedisKeys.DEAD, 0, -1))
        assertEquals(listOf("https://ok.test/1"), frontier("ok.test"))
        assertEquals(0, raw.llen(RedisKeys.LEGACY_QUEUE))
    }

    @Test
    fun `two reapers migrating the legacy queue at once move every url exactly once`() = runBlocking {
        val urls = (0 until 500).map { "https://h${it % 5}.test/$it" }
        raw.lpush(RedisKeys.LEGACY_QUEUE, *urls.toTypedArray())

        val results = (1..2).map { async(Dispatchers.IO) { reapOnce(redis, maxAttempts = 3) } }.awaitAll()

        assertEquals(500, results.sumOf { it.legacyMigrated })
        val migrated = (0 until 5).flatMap { frontier("h$it.test") }
        assertEquals(500, migrated.size)
        assertEquals(urls.toSet(), migrated.toSet())
    }
}
