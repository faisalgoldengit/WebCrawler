package org.example.metrics

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import java.util.concurrent.atomic.AtomicLong

private val log = org.slf4j.LoggerFactory.getLogger("SafeGauge")

private const val LOG_EVERY_MS = 60_000L

// A gauge whose value comes from Redis or Postgres. Micrometer reads it on every scrape, so a failure here
// must not break /metrics: it reports NaN and logs at most once a minute per gauge.
fun safeGauge(registry: MeterRegistry, name: String, description: String, read: () -> Number): Gauge {
    val lastLoggedMs = AtomicLong(0)
    return Gauge.builder(name) {
        try {
            read().toDouble()
        } catch (e: Exception) {
            val now = System.currentTimeMillis()
            val last = lastLoggedMs.get()
            if (now - last >= LOG_EVERY_MS && lastLoggedMs.compareAndSet(last, now)) {
                log.warn("gauge $name could not be read: ${e.javaClass.simpleName}: ${e.message}")
            }
            Double.NaN
        }
    }
        .description(description)
        .register(registry)
}
