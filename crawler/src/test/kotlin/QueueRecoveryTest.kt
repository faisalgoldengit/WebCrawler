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

    private val queue = RedisKeys.QUEUE

    @BeforeTest
    fun flush() { raw.flushAll() }

    @Test
    fun `processing lists of an instance without heartbeat are moved back to the queue`() = runBlocking {
        raw.lpush(RedisKeys.processing("dead-host-1:0"), "a")
        raw.lpush(RedisKeys.processing("dead-host-1:1"), "b")

        val result = reapOnce(redis, maxAttempts = 3)

        assertEquals(ReapResult(requeued = 2, deadLettered = 0), result)
        assertEquals(setOf("a", "b"), raw.lrange(queue, 0, -1).toSet())
        assertEquals(emptyList(), redis.scanProcessingKeys())
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "a"))
    }

    @Test
    fun `processing lists of an instance with a heartbeat are left alone`() = runBlocking {
        val key = RedisKeys.processing("live-host-1:0")
        redis.heartbeat("live-host-1", ttlMs = 30_000)
        raw.lpush(key, "c")

        assertEquals(ReapResult(0, 0), reapOnce(redis, maxAttempts = 3))
        assertEquals(listOf("c"), raw.lrange(key, 0, -1))
        assertEquals(0, raw.llen(queue))
    }

    @Test
    fun `url that keeps crashing its instance ends up in the dead-letter list`() = runBlocking {
        val key = RedisKeys.processing("crashy-host-1:0")
        redis.pushUrl(queue, "poison")

        // Each round: a worker takes the URL, its process dies (no heartbeat), the reaper recovers it.
        repeat(3) {
            redis.takeUrl(queue, key, timeout = 1)
            assertEquals(ReapResult(requeued = 1, deadLettered = 0), reapOnce(redis, maxAttempts = 3))
        }
        redis.takeUrl(queue, key, timeout = 1)
        assertEquals(ReapResult(requeued = 0, deadLettered = 1), reapOnce(redis, maxAttempts = 3))

        assertEquals(listOf("poison"), raw.lrange(RedisKeys.DEAD, 0, -1))
        assertEquals(0, raw.llen(queue))
        assertEquals(0, raw.llen(key))
    }

    @Test
    fun `two reapers running at once move every url exactly once`() = runBlocking {
        val urls = (0 until 1_000).map { "https://a.com/$it" }
        urls.chunked(50).forEachIndexed { i, chunk ->
            raw.lpush(RedisKeys.processing("dead-host-$i:0"), *chunk.toTypedArray())
        }

        val results = (1..2).map { async(Dispatchers.IO) { reapOnce(redis, maxAttempts = 3) } }.awaitAll()

        assertEquals(1_000, results.sumOf { it.requeued })
        val queued = raw.lrange(queue, 0, -1)
        assertEquals(1_000, queued.size)                      // no duplicates...
        assertEquals(urls.toSet(), queued.toSet())            // ...and nothing lost
        assertEquals(emptyList(), redis.scanProcessingKeys())
    }
}
