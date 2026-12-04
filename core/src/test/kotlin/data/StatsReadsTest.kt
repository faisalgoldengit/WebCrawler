package org.example.data

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.containers.GenericContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import redis.clients.jedis.JedisPooled
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals

// The Redis reads behind GET /api/v1/stats.
@Testcontainers
class StatsReadsTest {

    companion object {
        @Container @JvmStatic
        val redisContainer = GenericContainer<Nothing>("redis:7-alpine").apply { withExposedPorts(6379) }

        lateinit var redis: RedisClient
        lateinit var raw: JedisPooled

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

    private fun n(url: String) = normalizeUrl(url)!!

    @BeforeTest
    fun flush() { raw.flushAll() }

    @Test
    fun `snapshot, inflight and live instances on an empty redis are all zero`() = runBlocking {
        assertEquals(FrontierSnapshot(0, 0, 0, 0, 0, 0), redis.frontierSnapshot())
        assertEquals(0L, redis.inflightTotal())
        assertEquals(0, redis.liveInstances())
        assertEquals(TopHosts(emptyList(), truncated = false), redis.topHosts())
    }

    @Test
    fun `snapshot reflects the frontier after seeding and one claim`() = runBlocking {
        redis.seed(listOf(n("https://a.test/1"), n("https://a.test/2"), n("https://b.test/1")))
        val worker = "inst-1:0"
        redis.claim(worker, RedisKeys.processing(worker), holdMs = 60_000, maxPages = 100)
        raw.lpush(RedisKeys.DEAD, "https://dead.test/")

        assertEquals(
            FrontierSnapshot(frontierSize = 2, visitedUrls = 3, hostsTracked = 2, hostsHeld = 1, claimed = 1, deadLettered = 1),
            redis.frontierSnapshot(),
        )
        assertEquals(1L, redis.inflightTotal())
    }

    @Test
    fun `live instances counts heartbeat keys`() = runBlocking {
        redis.heartbeat("inst-1", 30_000)
        redis.heartbeat("inst-2", 30_000)
        assertEquals(2, redis.liveInstances())
    }

    @Test
    fun `top hosts are ordered by queued urls and capped at the limit`() = runBlocking {
        val urls = (1..5).map { n("https://big.test/$it") } + (1..3).map { n("https://mid.test/$it") } + n("https://small.test/1")
        redis.seed(urls)

        val top = redis.topHosts(limit = 2)

        assertEquals(TopHosts(listOf(HostQueue("big.test", 5), HostQueue("mid.test", 3)), truncated = false), top)
    }

    @Test
    fun `top hosts are skipped when too many hosts are tracked`() = runBlocking {
        redis.seed((1..5).map { n("https://h$it.test/") })

        assertEquals(TopHosts(emptyList(), truncated = true), redis.topHosts(limit = 10, maxHosts = 4))
    }
}
