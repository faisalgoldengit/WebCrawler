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
class CrawlerMetrics(registry: MeterRegistry, private val queueSize: () -> Long){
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

    init {
        Gauge.builder("crawler.queue.size"){queueSize().toDouble()}
            .description("URLs waiting in the redis queue")
            .register(registry)
    }

    fun recordFetch(outcome: FetchOutcome,durationinNanos:Long) {
        fetchTimers.get(outcome)?.record(durationinNanos,TimeUnit.NANOSECONDS)
        pageCounters.get(outcome)?.increment()
    }
    inline fun <T> timeIndex(block: () -> T): T=indexTimer.timeBlock(block)

}
