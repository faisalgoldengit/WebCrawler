package org.example.crawler.metrics

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.example.data.Claim
import org.example.data.EnqueueResult
import org.example.data.EnqueueStatus
import org.example.data.MigrationResult
import org.example.data.RequeueResult
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class CrawlerMetricsTest {
    private val registry = SimpleMeterRegistry()
    private val metrics = CrawlerMetrics(registry, workersConfigured = 8, version = "1.2.3")

    // Every tag key a crawler meter may carry, with every value it may take.
    private val allowedTags = mapOf(
        "outcome" to FetchOutcome.entries.map { it.tag }.toSet(),
        "result" to setOf(
            "saved", "disallowed", "no_page", "error",                 // url.duration
            "allowed", "unavailable",                                  // robots.decision
            "url", "wait", "empty", "cap",                             // claim.result
            "new", "duplicate", "out_of_scope",                        // enqueue.result
            "requeued", "dead_lettered", "not_found",                  // retry.result
            "moved", "dead",                                           // legacy.migrated
        ),
        "source" to setOf("lru", "redis", "fetched"),
        "exception" to setOf(
            "JedisConnectionException", "JedisDataException", "JedisException", "IOException",
            "IllegalStateException", "IllegalArgumentException", "NullPointerException",
            "ClassCastException", "NumberFormatException", "other",
        ),
        "version" to setOf("1.2.3"),
    )

    private fun counter(name: String, vararg tags: String) = registry.counter(name, *tags).count()

    @Test
    fun `every meter is registered at zero`() {
        val names = registry.meters.map { it.id.name }.toSet()
        val expected = setOf(
            "crawler.fetch.duration", "crawler.pages.crawled", "crawler.page.bytes", "crawler.parse.duration",
            "crawler.url.duration", "crawler.index.duration", "crawler.index.errors", "crawler.robots.lookup",
            "crawler.robots.decision", "crawler.cooldown.capped", "crawler.release.fenced", "crawler.reaper.requeued",
            "crawler.reaper.pass.duration", "crawler.reaper.dead_instances", "crawler.dead_lettered",
            "crawler.retry.result", "crawler.leftovers.recovered", "crawler.drain.returned",
            "crawler.heartbeat.failures", "crawler.legacy.migrated", "crawler.claim.result", "crawler.claim.duration",
            "crawler.claim.lateness", "crawler.domain.slot.duration", "crawler.enqueue.result",
            "crawler.worker.errors", "crawler.workers.busy", "crawler.workers.configured", "crawler.instance.info",
            "crawler.frontier.size", "crawler.domains.tracked", "crawler.domains.held", "crawler.inflight",
            "crawler.dead.size", "crawler.claimed",
        )
        assertEquals(expected, names)
        assertTrue(registry.meters.all { !it.id.description.isNullOrBlank() }, "every meter has a description")
        assertEquals(8.0, registry.get("crawler.workers.configured").gauge().value())
        assertEquals(1.0, registry.get("crawler.instance.info").tag("version", "1.2.3").gauge().value())
    }

    @Test
    fun `tags only take values from their fixed sets`() {
        // Exercise every record method, including the unknown-exception path.
        FetchOutcome.entries.forEach { metrics.recordFetch(it, 1_000) }
        UrlResult.entries.forEach { metrics.recordUrl(it, 1_000) }
        RobotsSource.entries.forEach { metrics.recordRobotsLookup(it) }
        RobotsDecision.entries.forEach { metrics.recordRobotsDecision(it) }
        RequeueResult.entries.forEach { metrics.recordRetry(it) }
        metrics.recordWorkerError(java.io.IOException("x"))
        metrics.recordWorkerError(object : RuntimeException("anonymous") {})
        metrics.recordWorkerError(UnsupportedOperationException("not in the list"))

        for (meter in registry.meters) {
            for (tag in meter.id.tags) {
                val allowed = allowedTags[tag.key] ?: error("unexpected tag key ${tag.key} on ${meter.id.name}")
                assertTrue(tag.value in allowed, "${meter.id.name}{${tag.key}=${tag.value}}")
            }
        }
        assertEquals(2.0, counter("crawler.worker.errors", "exception", "other"))
        assertEquals(1.0, counter("crawler.worker.errors", "exception", "IOException"))
    }

    @Test
    fun `fetch records the timer and the page counter of its outcome`() {
        metrics.recordFetch(FetchOutcome.HTTP_5XX, 2_000_000)

        assertEquals(1, registry.timer("crawler.fetch.duration", "outcome", "http_5xx").count())
        assertEquals(1.0, counter("crawler.pages.crawled", "outcome", "http_5xx"))
        assertEquals(0.0, counter("crawler.pages.crawled", "outcome", "success"))
    }

    @Test
    fun `claim counts the result, and lateness only for a url`() {
        metrics.recordClaim(Claim.Url("a.test", "https://a.test/", lateMs = 250), 1_000)
        metrics.recordClaim(Claim.Wait(100), 1_000)
        metrics.recordClaim(Claim.Empty, 1_000)
        metrics.recordClaim(Claim.Cap, 1_000)

        val lateness = registry.timer("crawler.claim.lateness")
        assertEquals(1, lateness.count())
        assertEquals(250.0, lateness.totalTime(TimeUnit.MILLISECONDS))
        listOf("url", "wait", "empty", "cap").forEach { assertEquals(1.0, counter("crawler.claim.result", "result", it)) }
        assertEquals(4, registry.timer("crawler.claim.duration").count())
    }

    @Test
    fun `workers busy goes up and down`() {
        metrics.workerBusy(); metrics.workerBusy(); metrics.workerIdle()
        assertEquals(1.0, registry.get("crawler.workers.busy").gauge().value())
    }

    @Test
    fun `counters move by the given amounts`() {
        metrics.recordEnqueue(EnqueueResult(listOf(EnqueueStatus.NEW, EnqueueStatus.NEW, EnqueueStatus.OUT_OF_SCOPE)))
        metrics.recordLegacyMigrated(MigrationResult(moved = 3, dead = 1))
        metrics.recordLeftoversRecovered(2)
        metrics.recordDrainReturned(4)
        metrics.recordDeadInstances(1)
        metrics.recordReaperRequeued(5)
        metrics.recordDeadLettered(2)
        metrics.recordHeartbeatFailure()
        metrics.recordCooldownCapped()
        metrics.recordReleaseFenced()
        metrics.recordIndexError()
        metrics.recordPageBytes(4096)
        metrics.recordParse(1_000)
        metrics.recordReaperPass(1_000)
        metrics.recordSlot(1_000)

        assertEquals(2.0, counter("crawler.enqueue.result", "result", "new"))
        assertEquals(1.0, counter("crawler.enqueue.result", "result", "out_of_scope"))
        assertEquals(3.0, counter("crawler.legacy.migrated", "result", "moved"))
        assertEquals(1.0, counter("crawler.legacy.migrated", "result", "dead"))
        assertEquals(2.0, counter("crawler.leftovers.recovered"))
        assertEquals(4.0, counter("crawler.drain.returned"))
        assertEquals(1.0, counter("crawler.reaper.dead_instances"))
        assertEquals(5.0, counter("crawler.reaper.requeued"))
        assertEquals(2.0, counter("crawler.dead_lettered"))
        assertEquals(1.0, counter("crawler.heartbeat.failures"))
        assertEquals(1.0, counter("crawler.cooldown.capped"))
        assertEquals(1.0, counter("crawler.release.fenced"))
        assertEquals(1.0, counter("crawler.index.errors"))
        assertEquals(4096.0, registry.summary("crawler.page.bytes").totalAmount())
        assertEquals(1, registry.timer("crawler.parse.duration").count())
        assertEquals(1, registry.timer("crawler.reaper.pass.duration").count())
        assertEquals(1, registry.timer("crawler.domain.slot.duration").count())
    }

    @Test
    fun `redis gauges report NaN instead of throwing`() {
        val failing = SimpleMeterRegistry()
        CrawlerMetrics(failing, frontierSize = { error("redis down") }, deadSize = { error("redis down") })

        assertTrue(failing.get("crawler.frontier.size").gauge().value().isNaN())
        assertTrue(failing.get("crawler.dead.size").gauge().value().isNaN())
    }
}
