package org.example.data

import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.containers.GenericContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import redis.clients.jedis.JedisPooled
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

// Redis-level tests for the reliable queue primitives (take-by-move, ack, requeue, dead-letter, drain).
@Testcontainers
class ReliableQueueTest {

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

    private val queue = RedisKeys.QUEUE
    private val processing = RedisKeys.processing("host-1:0")

    @BeforeTest
    fun flush() { raw.flushAll() }

    @Test
    fun `taken url is in the processing list and not in the queue`() = runTest {
        redis.pushUrl(queue, "https://a.com/1")

        assertEquals("https://a.com/1", redis.takeUrl(queue, processing, timeout = 1))
        assertEquals(listOf("https://a.com/1"), raw.lrange(processing, 0, -1))
        assertEquals(0, raw.llen(queue))
    }

    @Test
    fun `take keeps FIFO order of LPUSH producers`() = runTest {
        redis.pushUrl(queue, "first")
        redis.pushUrl(queue, "second")

        assertEquals("first", redis.takeUrl(queue, processing, timeout = 1))
    }

    @Test
    fun `take returns null on timeout`() = runTest {
        assertNull(redis.takeUrl(queue, processing, timeout = 1))
    }

    @Test
    fun `ack empties the processing list and clears attempts`() = runTest {
        redis.pushUrl(queue, "u")
        redis.takeUrl(queue, processing, timeout = 1)
        raw.hset(RedisKeys.ATTEMPTS, "u", "2")

        redis.ackUrl(processing, "u", clearAttempts = true)

        assertEquals(0, raw.llen(processing))
        assertNull(raw.hget(RedisKeys.ATTEMPTS, "u"))
    }

    @Test
    fun `ack without clearAttempts keeps the attempts counter`() = runTest {
        raw.lpush(processing, "u")
        raw.hset(RedisKeys.ATTEMPTS, "u", "2")

        redis.ackUrl(processing, "u", clearAttempts = false)

        assertEquals(0, raw.llen(processing))
        assertEquals("2", raw.hget(RedisKeys.ATTEMPTS, "u"))
    }

    @Test
    fun `rate-limited requeue leaves the url in the queue only`() = runTest {
        redis.pushUrl(queue, "u")
        redis.takeUrl(queue, processing, timeout = 1)
        raw.hset(RedisKeys.ATTEMPTS, "u", "1")

        redis.requeueRateLimited(queue, processing, "u")

        assertEquals(listOf("u"), raw.lrange(queue, 0, -1))
        assertEquals(0, raw.llen(processing))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "u"))   // not a crash: counter untouched
    }

    @Test
    fun `retryFailed moves the url back to the queue and counts the attempt`() = runTest {
        raw.lpush(processing, "u")

        assertEquals(RequeueResult.REQUEUED, redis.retryFailed(queue, processing, "u", maxAttempts = 3))
        assertEquals(listOf("u"), raw.lrange(queue, 0, -1))
        assertEquals(0, raw.llen(processing))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "u"))
    }

    @Test
    fun `retryFailed dead-letters after maxAttempts`() = runTest {
        raw.hset(RedisKeys.ATTEMPTS, "u", "3")
        raw.lpush(processing, "u")

        assertEquals(RequeueResult.DEAD_LETTERED, redis.retryFailed(queue, processing, "u", maxAttempts = 3))
        assertEquals(listOf("u"), raw.lrange(RedisKeys.DEAD, 0, -1))
        assertEquals(0, raw.llen(queue))
        assertEquals(0, raw.llen(processing))
    }

    @Test
    fun `retryFailed does nothing when the url is not in the processing list`() = runTest {
        assertEquals(RequeueResult.NOT_FOUND, redis.retryFailed(queue, processing, "u", maxAttempts = 3))
        assertEquals(0, raw.llen(queue))
        assertNull(raw.hget(RedisKeys.ATTEMPTS, "u"))
    }

    @Test
    fun `reapOne requeues one element and counts the attempt`() = runTest {
        raw.lpush(processing, "u")

        assertEquals(RequeueResult.REQUEUED, redis.reapOne(queue, processing, maxAttempts = 3))
        assertNull(redis.reapOne(queue, processing, maxAttempts = 3))     // list now empty
        assertEquals(listOf("u"), raw.lrange(queue, 0, -1))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "u"))
    }

    @Test
    fun `drain moves everything back without counting attempts`() = runTest {
        raw.lpush(processing, "a", "b")

        assertEquals(2, redis.drainProcessing(queue, processing))
        assertEquals(setOf("a", "b"), raw.lrange(queue, 0, -1).toSet())
        assertEquals(0, raw.llen(processing))
        assertEquals(0, raw.hlen(RedisKeys.ATTEMPTS))
    }

    @Test
    fun `heartbeat sets an expiring alive key that clearHeartbeat removes`() = runTest {
        assertFalse(redis.isAlive("host-1"))

        redis.heartbeat("host-1", ttlMs = 30_000)
        assertTrue(redis.isAlive("host-1"))
        assertTrue(raw.pttl(RedisKeys.alive("host-1")) in 1..30_000)

        redis.clearHeartbeat("host-1")
        assertFalse(redis.isAlive("host-1"))
    }

    @Test
    fun `scan finds processing lists and processingLength sums them`() = runTest {
        val other = RedisKeys.processing("host-1:1")
        raw.lpush(processing, "a")
        raw.lpush(other, "b")
        raw.lpush(queue, "c")

        assertEquals(setOf(processing, other), redis.scanProcessingKeys().toSet())
        assertEquals(2, redis.processingLength(listOf(processing, other, RedisKeys.processing("host-1:2"))))
    }

    @Test
    fun `instance id is parsed out of a processing key`() {
        assertEquals("host-1", RedisKeys.instanceIdOf(RedisKeys.processing("host-1:7")))
        assertNull(RedisKeys.instanceIdOf("crawler:queue"))
    }
}
