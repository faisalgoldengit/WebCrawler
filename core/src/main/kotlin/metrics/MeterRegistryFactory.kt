package org.example.metrics

import io.micrometer.core.instrument.Meter
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics
import io.micrometer.core.instrument.binder.system.ProcessorMetrics
import io.micrometer.core.instrument.binder.system.UptimeMetrics
import io.micrometer.core.instrument.config.MeterFilter
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import java.time.Duration

private val HISTOGRAM_PREFIXES = listOf("search.","crawler.","api.")
// Third-party timers we also want as _bucket series (Hikari's connection acquire time).
private val EXTRA_TIMER_PREFIXES = listOf("hikaricp.")

fun createMeterRegistry(appName: String, bindJvmMetrics: Boolean = true): PrometheusMeterRegistry{

    val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)
    registry.config().commonTags("application", appName)

    registry.config().meterFilter(object : MeterFilter {
        override fun configure(id: Meter.Id, config: DistributionStatisticConfig): DistributionStatisticConfig? {
            val ours = HISTOGRAM_PREFIXES.any{id.name.startsWith(it)}
            val histogram = when {
                id.type == Meter.Type.TIMER && (ours || EXTRA_TIMER_PREFIXES.any { id.name.startsWith(it) }) ->
                    DistributionStatisticConfig.builder()
                        .minimumExpectedValue(Duration.ofMillis(1).toNanos().toDouble())
                        .maximumExpectedValue(Duration.ofSeconds(10).toNanos().toDouble())
                // Sizes: 1 KB to 10 MB.
                id.type == Meter.Type.DISTRIBUTION_SUMMARY && ours && id.baseUnit == "bytes" ->
                    DistributionStatisticConfig.builder()
                        .minimumExpectedValue(1024.0)
                        .maximumExpectedValue(10.0 * 1024 * 1024)
                // Other counts (e.g. search matches): 1 to a million.
                id.type == Meter.Type.DISTRIBUTION_SUMMARY && ours ->
                    DistributionStatisticConfig.builder()
                        .minimumExpectedValue(1.0)
                        .maximumExpectedValue(1_000_000.0)
                else -> return config
            }
            return histogram.percentilesHistogram(true).build().merge(config)
        }

    })

    if(bindJvmMetrics){
        ClassLoaderMetrics().bindTo(registry)
        JvmMemoryMetrics().bindTo(registry)
        JvmGcMetrics().bindTo(registry)
        JvmThreadMetrics().bindTo(registry)
        ProcessorMetrics().bindTo(registry)
        UptimeMetrics().bindTo(registry)
    }
    return registry
}
