package org.example

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import redis.clients.jedis.JedisPooled
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

// End-to-end politeness: real workers, real Lua scripts, fake 300 ms fetch, 200 ms crawl delay.
@Testcontainers
class PolitenessTest {

    companion object {
        @Container @JvmStatic
        val container = redisContainer()

        lateinit var redis: RedisClient
        lateinit var raw: JedisPooled

        @BeforeAll @JvmStatic
        fun connect() {
            redis = RedisClient(container.host, container.getMappedPort(6379), maxTotal = 40)
            raw = JedisPooled(container.host, container.getMappedPort(6379))
        }

        @AfterAll @JvmStatic
        fun close() {
            redis.close()
            raw.close()
        }
    }

    private data class Fetch(val host: String, val startMs: Double, val endMs: Double)

    private val fetchMs = 300L
    private val crawlDelayMs = 200L
    private val pagesPerHost = 8

    @BeforeTest
    fun flush() { raw.flushAll() }

    // Runs `workers` workers until every page is fetched and they go idle; returns every fetch interval.
    private fun crawl(hosts: List<String>, workers: Int): List<Fetch> = runBlocking {
        redis.seed(hosts.flatMap { h -> (1..pagesPerHost).map { n("https://$h/p$it") } })
        val fetches = CopyOnWriteArrayList<Fetch>()
        val metrics = testMetrics()
        val ctx = testContext(redis, fetcher = { url ->
            val start = System.nanoTime() / 1e6
            delay(fetchMs)
            fetches += Fetch(n(url).host, start, System.nanoTime() / 1e6)
            FetchedPage(url, SIMPLE_HTML)
        }, metrics = metrics, minCrawlDelayMs = crawlDelayMs)
        val settings = WorkerSettings(maxPages = 10_000, maxAttempts = 3, holdMs = 60_000, claimMaxWaitMs = 100, idleExitMs = 500)
        val running = AtomicBoolean(true)

        withTimeout(30_000) {
            (0 until workers).map { i ->
                val workerId = "polite:$i"
                launch(Dispatchers.IO) {
                    runWorker(workerId, redis, running, settings, metrics) { claim -> processUrl(claim, workerId, ctx) }
                }
            }.forEach { it.join() }
        }
        assertEquals(hosts.size * pagesPerHost, fetches.size)
        fetches.sortedBy { it.startMs }
    }

    private fun assertPolitePerHost(fetches: List<Fetch>) {
        fetches.groupBy { it.host }.forEach { (host, list) ->
            list.zipWithNext().forEach { (a, b) ->
                assertTrue(b.startMs >= a.endMs, "$host: overlapping fetches $a / $b")
                val gap = b.startMs - a.endMs
                assertTrue(gap >= crawlDelayMs - 20, "$host: gap of ${"%.0f".format(gap)} ms < $crawlDelayMs ms")
            }
        }
    }

    private fun maxInFlight(fetches: List<Fetch>): Int {
        val events = fetches.flatMap { listOf(it.startMs to 1, it.endMs to -1) }.sortedWith(compareBy({ it.first }, { it.second }))
        var current = 0
        return events.maxOf { current += it.second; current }
    }

    private fun throughput(fetches: List<Fetch>) = fetches.size / (fetches.maxOf { it.endMs } - fetches.minOf { it.startMs })

    @Test
    fun `one host, 20 workers - never overlapping and always spaced by the crawl delay`() {
        val fetches = crawl(listOf("one.test"), workers = 20)

        assertPolitePerHost(fetches)
        assertEquals(1, maxInFlight(fetches))
        assertEquals(0, raw.hlen(RedisKeys.DOMAINS_HOLDER))
    }

    @Test
    fun `three hosts, 10 workers - three fetches in flight and about three times the throughput`() {
        val single = throughput(crawl(listOf("solo.test"), workers = 10))
        raw.flushAll()
        val fetches = crawl(listOf("h1.test", "h2.test", "h3.test"), workers = 10)

        assertPolitePerHost(fetches)
        assertEquals(3, maxInFlight(fetches))
        val ratio = throughput(fetches) / single
        assertTrue(ratio >= 2.4, "throughput ratio was ${"%.2f".format(ratio)}")
    }
}
