package org.example.crawler.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.example.metrics.timeBlock
import java.util.concurrent.TimeUnit

enum class FetchOutcome(val tag: String){
    SUCCESS("success"),
    ERROR("error"),
    TIMEOUT("timeout"),
}
class CrawlerMetrics(
    registry: MeterRegistry,
    private val queueSize: () -> Long,
    private val inflight: () -> Long = { 0L },     // URLs in this instance's processing lists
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

    private val reaperRequeued = Counter.builder("crawler.reaper.requeued")
        .description("URLs moved back to the queue from processing lists of dead instances")
        .register(registry)

    private val deadLettered = Counter.builder("crawler.dead_lettered")
        .description("URLs moved to crawler:dead after failing more than MAX_ATTEMPTS times")
        .register(registry)

    init {
        Gauge.builder("crawler.queue.size"){queueSize().toDouble()}
            .description("URLs waiting in the redis queue")
            .register(registry)
        Gauge.builder("crawler.inflight"){inflight().toDouble()}
            .description("URLs currently held in this instance's processing lists")
            .register(registry)
    }

    fun recordReaperRequeued(count: Int) = reaperRequeued.increment(count.toDouble())
    fun recordDeadLettered(count: Int = 1) = deadLettered.increment(count.toDouble())

    fun recordFetch(outcome: FetchOutcome,durationinNanos:Long) {
        fetchTimers.get(outcome)?.record(durationinNanos,TimeUnit.NANOSECONDS)
        pageCounters.get(outcome)?.increment()
    }
    inline fun <T> timeIndex(block: () -> T): T=indexTimer.timeBlock(block)

}
