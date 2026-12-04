package org.example

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.example.data.Claim
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import redis.clients.jedis.JedisPooled
import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

// processUrl must RELEASE the host exactly once per claim on every path, with the right cooldown.
@Testcontainers
class SlotReleaseTest {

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

    private val workerId = "slot-host:0"
    private val registry = SimpleMeterRegistry()
    private val metrics = testMetrics(registry)
    private val fetches = AtomicInteger()

    @BeforeTest
    fun flush() { raw.flushAll() }

    private suspend fun claim(url: String): Claim.Url {
        redis.seed(listOf(n(url)))
        return redis.claim(workerId, RedisKeys.processing(workerId), holdMs = 60_000, maxPages = 1_000) as Claim.Url
    }

    private fun releases() = registry.timer("crawler.domain.slot.duration").count()
    private fun urlResults(result: String) = registry.timer("crawler.url.duration", "result", result).count()
    private fun redisNowMs() =
        raw.eval("local t = redis.call('TIME') return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)") as Long
    private fun cooldownLeftMs(host: String) = raw.zscore(RedisKeys.DOMAINS_READY, host)!!.toLong() - redisNowMs()

    private fun assertReleasedOnce(host: String) {
        assertEquals(1L, releases())
        assertNull(raw.hget(RedisKeys.DOMAINS_HOLDER, host))
    }

    @Test
    fun `success releases once with the minimum crawl delay`() = runBlocking {
        val claim = claim("https://a.test/1")
        processUrl(claim, workerId, testContext(redis, { fetches.incrementAndGet(); FetchedPage(it, SIMPLE_HTML) }, metrics))

        assertEquals(1, fetches.get())
        assertReleasedOnce("a.test")
        assertTrue(cooldownLeftMs("a.test") in 100..200, "cooldown ${cooldownLeftMs("a.test")}")
        assertEquals(1L, urlResults("saved"))
        assertEquals(1.0, registry.counter("crawler.robots.decision", "result", "allowed").count())
        assertEquals(1.0, registry.counter("crawler.robots.lookup", "source", "fetched").count())
    }

    @Test
    fun `fetch failure releases once`() = runBlocking {
        val claim = claim("https://a.test/1")
        val ctx = testContext(redis, { throw IOException("connection reset") }, metrics)

        assertFailsWith<IOException> { processUrl(claim, workerId, ctx) }
        assertReleasedOnce("a.test")
        assertTrue(cooldownLeftMs("a.test") in 100..200)
        assertEquals(1L, urlResults("error"))
    }

    @Test
    fun `disallowed url releases once without fetching the page`() = runBlocking {
        val claim = claim("https://a.test/private/1")
        val robots = testRobots(redis, "User-agent: *\nDisallow: /private", metrics = metrics)
        processUrl(claim, workerId, testContext(redis, { fetches.incrementAndGet(); null }, metrics, robots))

        assertEquals(0, fetches.get())
        assertReleasedOnce("a.test")
        assertTrue(cooldownLeftMs("a.test") in 100..200)        // robots.txt itself was a request to the host
        assertEquals(1L, urlResults("disallowed"))
        assertEquals(1.0, registry.counter("crawler.robots.decision", "result", "disallowed").count())
    }

    @Test
    fun `no request to the host in the slot means no cooldown`() = runBlocking {
        val robots = testRobots(redis, "User-agent: *\nDisallow: /private", metrics = metrics)
        robots.policyFor("https://a.test/", "a.test") { }        // robots.txt now cached
        val claim = claim("https://a.test/private/1")

        processUrl(claim, workerId, testContext(redis, { fetches.incrementAndGet(); null }, metrics, robots))

        assertReleasedOnce("a.test")
        assertTrue(cooldownLeftMs("a.test") <= 0)
        assertEquals(1.0, registry.counter("crawler.robots.lookup", "source", "lru").count())
    }

    @Test
    fun `cancellation mid-fetch releases once`() = runBlocking {
        val claim = claim("https://a.test/1")
        val fetching = CompletableDeferred<Unit>()
        val ctx = testContext(redis, { fetching.complete(Unit); awaitCancellation() }, metrics)

        val job = launch(Dispatchers.IO) { processUrl(claim, workerId, ctx) }
        withTimeout(10_000) { fetching.await() }
        job.cancelAndJoin()

        assertReleasedOnce("a.test")
        assertEquals(0L, registry.find("crawler.url.duration").timers().sumOf { it.count() })   // not an outcome
    }

    @Test
    fun `robots crawl-delay above the maximum is capped`() = runBlocking {
        val claim = claim("https://a.test/1")
        val robots = testRobots(redis, "User-agent: *\nCrawl-delay: 120")
        processUrl(claim, workerId, testContext(redis, { FetchedPage(it, SIMPLE_HTML) }, metrics, robots, maxCrawlDelayMs = 5_000))

        assertTrue(cooldownLeftMs("a.test") in 4_800..5_000)
        assertEquals(1.0, registry.counter("crawler.cooldown.capped").count())
    }
}
