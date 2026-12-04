package org.example.crawler.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.example.data.Claim
import org.example.data.EnqueueResult
import org.example.metrics.timeBlock
import java.util.concurrent.TimeUnit

enum class FetchOutcome(val tag: String){
    SUCCESS("success"),
    ERROR("error"),
    TIMEOUT("timeout"),
}
class CrawlerMetrics(
    registry: MeterRegistry,
    private val frontierSize: () -> Long = { 0L },     // URLs waiting across all host frontiers
    private val domainsTracked: () -> Long = { 0L },   // hosts in crawler:domains:ready
    private val domainsHeld: () -> Long = { 0L },      // hosts currently claimed by a worker
    private val inflight: () -> Long = { 0L },         // URLs in this instance's processing lists
){
    private val fetchTimers: Map<FetchOutcome,Timer> = FetchOutcome.entries.associateWith { outcome ->
        Timer.builder("crawler.fetch.duration")
            .description("HTTP fetch time per page")
            .tag("outcome",outcome.tag)
            .register(registry)

    }

    private val pageCounters: Map<FetchOutcome, Counter> = FetchOutcome.entries.associateWith { outcome ->
        Counter.builder("crawler.pages.crawled")
            .description("Pages processed, by outcome")
            .tag("outcome",outcome.tag)
            .register(registry)

    }

    @PublishedApi
    internal val indexTimer= Timer.builder("crawler.index.duration")
        .description("Time to store a page in Postgres")
        .register(registry)

    private val indexErrors = Counter.builder("crawler.index.errors")
        .description("Pages that could not be stored in Postgres")
        .register(registry)

    private val reaperRequeued = Counter.builder("crawler.reaper.requeued")
        .description("URLs moved back to their frontier from processing lists of dead instances")
        .register(registry)

    private val deadLettered = Counter.builder("crawler.dead_lettered")
        .description("URLs moved to crawler:dead (failed more than MAX_ATTEMPTS times, or malformed legacy entries)")
        .register(registry)

    private val claimResults = listOf("url", "wait", "empty", "cap").associateWith { result ->
        Counter.builder("crawler.claim.result")
            .description("CLAIM outcomes: got a URL, waiting for a host's cooldown, nothing to crawl, page cap reached")
            .tag("result", result)
            .register(registry)
    }

    private val claimTimer = Timer.builder("crawler.claim.duration")
        .description("Round trip of the CLAIM script")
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

    init {
        Gauge.builder("crawler.frontier.size"){frontierSize().toDouble()}
            .description("URLs waiting across all host frontiers")
            .register(registry)
        Gauge.builder("crawler.domains.tracked"){domainsTracked().toDouble()}
            .description("Hosts with pending URLs or a cooldown (crawler:domains:ready)")
            .register(registry)
        Gauge.builder("crawler.domains.held"){domainsHeld().toDouble()}
            .description("Hosts currently held by a worker")
            .register(registry)
        Gauge.builder("crawler.inflight"){inflight().toDouble()}
            .description("URLs currently held in this instance's processing lists")
            .register(registry)
    }

    fun recordReaperRequeued(count: Int) = reaperRequeued.increment(count.toDouble())
    fun recordDeadLettered(count: Int = 1) = deadLettered.increment(count.toDouble())
    fun recordIndexError() = indexErrors.increment()

    fun recordClaim(claim: Claim, durationInNanos: Long) {
        claimTimer.record(durationInNanos, TimeUnit.NANOSECONDS)
        val result = when (claim) {
            is Claim.Url -> "url"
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

    fun recordFetch(outcome: FetchOutcome,durationinNanos:Long) {
        fetchTimers.get(outcome)?.record(durationinNanos,TimeUnit.NANOSECONDS)
        pageCounters.get(outcome)?.increment()
    }
    inline fun <T> timeIndex(block: () -> T): T=indexTimer.timeBlock(block)

}
