package org.example.crawler.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.example.data.Claim
import org.example.data.EnqueueResult
import org.example.data.MigrationResult
import org.example.data.RequeueResult
import org.example.metrics.safeGauge
import org.example.metrics.timeBlock
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

// Rules for every meter here:
//   - Tags only from the small fixed sets below. Never a URL, host, path, instance id or exception message;
//     exception tags are the simple class name, `other` outside KNOWN_EXCEPTIONS.
//   - Lowercase dot-separated names in base units (exported as _seconds, _bytes, _total).
//   - Every meter has a description and is registered in this constructor, so /metrics lists it at zero.
//   - Gauges that call Redis are O(1), one round trip, and never throw (safeGauge: NaN + a log line a minute).

// One per fetch. success = 200 with HTML; not_html = any other 2xx, or HTML missing; http_3xx_other = a redirect
// the client did not follow (or too many of them).
enum class FetchOutcome(val tag: String) {
    SUCCESS("success"),
    HTTP_4XX("http_4xx"),
    HTTP_5XX("http_5xx"),
    HTTP_3XX_OTHER("http_3xx_other"),
    NOT_HTML("not_html"),
    TIMEOUT("timeout"),
    NETWORK_ERROR("network_error"),
}

// How one claimed URL ended.
enum class UrlResult(val tag: String) { SAVED("saved"), DISALLOWED("disallowed"), NO_PAGE("no_page"), ERROR("error") }

// Where a robots.txt policy came from.
enum class RobotsSource(val tag: String) { LRU("lru"), REDIS("redis"), FETCHED("fetched") }

// unavailable = robots.txt could not be fetched (5xx / network error); the URL is crawled.
enum class RobotsDecision(val tag: String) { ALLOWED("allowed"), DISALLOWED("disallowed"), UNAVAILABLE("unavailable") }

private val KNOWN_EXCEPTIONS = listOf(
    "JedisConnectionException", "JedisDataException", "JedisException", "IOException",
    "IllegalStateException", "IllegalArgumentException", "NullPointerException",
    "ClassCastException", "NumberFormatException",
)

class CrawlerMetrics(
    registry: MeterRegistry,
    workersConfigured: Int = 0,
    version: String = "dev",
    frontierSize: () -> Long = { 0L },     // URLs waiting across all host frontiers
    domainsTracked: () -> Long = { 0L },   // hosts in crawler:domains:ready
    domainsHeld: () -> Long = { 0L },      // hosts currently claimed by a worker
    inflight: () -> Long = { 0L },         // URLs in this instance's processing lists
    deadSize: () -> Long = { 0L },         // LLEN crawler:dead
    claimed: () -> Long = { 0L },          // value of crawler:claimed
){
    private val fetchTimers = FetchOutcome.entries.associateWith { outcome ->
        Timer.builder("crawler.fetch.duration")
            .description("HTTP fetch time per page")
            .tag("outcome", outcome.tag)
            .register(registry)
    }

    private val pageCounters = FetchOutcome.entries.associateWith { outcome ->
        Counter.builder("crawler.pages.crawled")
            .description("Pages fetched, by outcome")
            .tag("outcome", outcome.tag)
            .register(registry)
    }

    private val pageBytes = DistributionSummary.builder("crawler.page.bytes")
        .description("Size of the HTML pages read")
        .baseUnit("bytes")
        .register(registry)

    private val parseTimer = Timer.builder("crawler.parse.duration")
        .description("Time to parse a page with Jsoup")
        .register(registry)

    private val urlTimers = UrlResult.entries.associateWith { result ->
        Timer.builder("crawler.url.duration")
            .description("Whole handling of one claimed URL, from robots.txt to enqueueing its links")
            .tag("result", result.tag)
            .register(registry)
    }

    @PublishedApi
    internal val indexTimer = Timer.builder("crawler.index.duration")
        .description("Time to store a page in Postgres")
        .register(registry)

    private val indexErrors = Counter.builder("crawler.index.errors")
        .description("Pages that could not be stored in Postgres")
        .register(registry)

    private val robotsLookups = RobotsSource.entries.associateWith { source ->
        Counter.builder("crawler.robots.lookup")
            .description("robots.txt policy lookups, by where the policy came from")
            .tag("source", source.tag)
            .register(registry)
    }

    private val robotsDecisions = RobotsDecision.entries.associateWith { decision ->
        Counter.builder("crawler.robots.decision")
            .description("robots.txt decisions for claimed URLs")
            .tag("result", decision.tag)
            .register(registry)
    }

    private val cooldownCapped = Counter.builder("crawler.cooldown.capped")
        .description("Slots whose robots.txt Crawl-delay was above MAX_CRAWL_DELAY_MS and was capped")
        .register(registry)

    private val releaseFenced = Counter.builder("crawler.release.fenced")
        .description("RELEASEs refused because the worker's hold on the host had already expired")
        .register(registry)

    private val reaperRequeued = Counter.builder("crawler.reaper.requeued")
        .description("URLs moved back to their frontier from processing lists of dead instances")
        .register(registry)

    private val reaperPass = Timer.builder("crawler.reaper.pass.duration")
        .description("One reaper pass over every processing list")
        .register(registry)

    private val deadInstances = Counter.builder("crawler.reaper.dead_instances")
        .description("Dead instances found by reaper passes (one per instance per pass)")
        .register(registry)

    private val deadLettered = Counter.builder("crawler.dead_lettered")
        .description("URLs moved to crawler:dead (failed more than MAX_ATTEMPTS times, or malformed legacy entries)")
        .register(registry)

    private val retryResults = RequeueResult.entries.associateWith { result ->
        Counter.builder("crawler.retry.result")
            .description("URLs given back after a worker failed on them")
            .tag("result", result.name.lowercase())
            .register(registry)
    }

    private val leftoversRecovered = Counter.builder("crawler.leftovers.recovered")
        .description("URLs requeued at startup from this worker's processing list after a crash")
        .register(registry)

    private val drainReturned = Counter.builder("crawler.drain.returned")
        .description("In-flight URLs returned to their frontiers on graceful shutdown")
        .register(registry)

    private val heartbeatFailures = Counter.builder("crawler.heartbeat.failures")
        .description("Heartbeats that could not be written to Redis")
        .register(registry)

    private val legacyMigrated = listOf("moved", "dead").associateWith { result ->
        Counter.builder("crawler.legacy.migrated")
            .description("Entries of the pre-frontier crawler:queue moved into host frontiers, or dead-lettered")
            .tag("result", result)
            .register(registry)
    }

    private val claimResults = listOf("url", "wait", "empty", "cap").associateWith { result ->
        Counter.builder("crawler.claim.result")
            .description("CLAIM outcomes: got a URL, waiting for a host's cooldown, nothing to crawl, page cap reached")
            .tag("result", result)
            .register(registry)
    }

    private val claimTimer = Timer.builder("crawler.claim.duration")
        .description("Round trip of the CLAIM script")
        .register(registry)

    private val claimLateness = Timer.builder("crawler.claim.lateness")
        .description("How long a ready host waited for a free worker. High: add workers; near 0: hosts are the bottleneck")
        .register(registry)

    private val slotTimer = Timer.builder("crawler.domain.slot.duration")
        .description("Time a worker holds a host: from CLAIM to RELEASE")
        .register(registry)

    private val enqueueResults = listOf("new", "duplicate", "out_of_scope").associateWith { result ->
        Counter.builder("crawler.enqueue.result")
            .description("Discovered links by ENQUEUE outcome")
            .tag("result", result)
            .register(registry)
    }

    private val workerErrors = (KNOWN_EXCEPTIONS + "other").associateWith { exception ->
        Counter.builder("crawler.worker.errors")
            .description("Unexpected exceptions in a worker loop, by exception class")
            .tag("exception", exception)
            .register(registry)
    }

    private val workersBusy = AtomicInteger(0)

    init {
        Gauge.builder("crawler.workers.busy", workersBusy) { it.get().toDouble() }
            .description("Workers currently handling a URL")
            .register(registry)
        Gauge.builder("crawler.workers.configured") { workersConfigured.toDouble() }
            .description("Worker coroutines of this instance (WORKERS)")
            .register(registry)
        Gauge.builder("crawler.instance.info") { 1.0 }
            .description("Always 1; the version tag identifies the build")
            .tag("version", version)
            .register(registry)

        safeGauge(registry, "crawler.frontier.size", "URLs waiting across all host frontiers", frontierSize)
        safeGauge(registry, "crawler.domains.tracked", "Hosts with pending URLs or a cooldown (crawler:domains:ready)", domainsTracked)
        safeGauge(registry, "crawler.domains.held", "Hosts currently held by a worker", domainsHeld)
        safeGauge(registry, "crawler.inflight", "URLs currently held in this instance's processing lists", inflight)
        safeGauge(registry, "crawler.dead.size", "URLs in crawler:dead", deadSize)
        safeGauge(registry, "crawler.claimed", "URLs claimed so far across all instances (crawler:claimed, the page cap counter)", claimed)
    }

    fun recordFetch(outcome: FetchOutcome, durationInNanos: Long) {
        fetchTimers.getValue(outcome).record(durationInNanos, TimeUnit.NANOSECONDS)
        pageCounters.getValue(outcome).increment()
    }

    fun recordPageBytes(bytes: Int) = pageBytes.record(bytes.toDouble())
    fun recordParse(durationInNanos: Long) = parseTimer.record(durationInNanos, TimeUnit.NANOSECONDS)
    fun recordUrl(result: UrlResult, durationInNanos: Long) =
        urlTimers.getValue(result).record(durationInNanos, TimeUnit.NANOSECONDS)

    inline fun <T> timeIndex(block: () -> T): T = indexTimer.timeBlock(block)
    fun recordIndexError() = indexErrors.increment()

    fun recordRobotsLookup(source: RobotsSource) = robotsLookups.getValue(source).increment()
    fun recordRobotsDecision(decision: RobotsDecision) = robotsDecisions.getValue(decision).increment()
    fun recordCooldownCapped() = cooldownCapped.increment()
    fun recordReleaseFenced() = releaseFenced.increment()

    fun recordClaim(claim: Claim, durationInNanos: Long) {
        claimTimer.record(durationInNanos, TimeUnit.NANOSECONDS)
        val result = when (claim) {
            is Claim.Url -> {
                claimLateness.record(claim.lateMs, TimeUnit.MILLISECONDS)
                "url"
            }
            is Claim.Wait -> "wait"
            Claim.Empty -> "empty"
            Claim.Cap -> "cap"
        }
        claimResults.getValue(result).increment()
    }

    fun recordSlot(durationInNanos: Long) = slotTimer.record(durationInNanos, TimeUnit.NANOSECONDS)

    fun recordEnqueue(result: EnqueueResult) {
        enqueueResults.getValue("new").increment(result.new.toDouble())
        enqueueResults.getValue("duplicate").increment(result.duplicate.toDouble())
        enqueueResults.getValue("out_of_scope").increment(result.outOfScope.toDouble())
    }

    fun workerBusy() = workersBusy.incrementAndGet()
    fun workerIdle() = workersBusy.decrementAndGet()

    fun recordWorkerError(e: Throwable) {
        val name = e.javaClass.simpleName
        workerErrors.getValue(if (name in KNOWN_EXCEPTIONS) name else "other").increment()
    }

    fun recordRetry(result: RequeueResult) = retryResults.getValue(result).increment()
    fun recordLeftoversRecovered(count: Int) = leftoversRecovered.increment(count.toDouble())
    fun recordDrainReturned(count: Int) = drainReturned.increment(count.toDouble())
    fun recordHeartbeatFailure() = heartbeatFailures.increment()

    fun recordReaperPass(durationInNanos: Long) = reaperPass.record(durationInNanos, TimeUnit.NANOSECONDS)
    fun recordDeadInstances(count: Int) = deadInstances.increment(count.toDouble())
    fun recordReaperRequeued(count: Int) = reaperRequeued.increment(count.toDouble())
    fun recordDeadLettered(count: Int = 1) = deadLettered.increment(count.toDouble())

    fun recordLegacyMigrated(result: MigrationResult) {
        legacyMigrated.getValue("moved").increment(result.moved.toDouble())
        legacyMigrated.getValue("dead").increment(result.dead.toDouble())
    }
}
