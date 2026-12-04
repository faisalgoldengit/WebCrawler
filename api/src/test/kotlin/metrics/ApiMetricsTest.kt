package org.example.api.metrics

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.example.api.SeedResponse
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ApiMetricsTest {
    private val registry = SimpleMeterRegistry()
    private val metrics = ApiMetrics(registry)

    @Test
    fun `every meter is registered at zero, with only the fixed tag values`() {
        assertEquals(setOf("api.errors", "api.seeds.result", "api.stats.duration"), registry.meters.map { it.id.name }.toSet())
        assertEquals(
            setOf("validation_failed", "invalid_parameter", "bad_request", "unsupported_media_type",
                "internal_error", "not_found", "method_not_allowed"),
            registry.find("api.errors").counters().map { it.id.getTag("code") }.toSet(),
        )
        assertEquals(setOf("new", "duplicate"), registry.find("api.seeds.result").counters().map { it.id.getTag("result") }.toSet())
        assertTrue(registry.meters.all { !it.id.description.isNullOrBlank() })
    }

    @Test
    fun `errors are counted by code`() {
        metrics.recordError(ApiMetrics.ErrorCode.NOT_FOUND)
        metrics.recordError(ApiMetrics.ErrorCode.NOT_FOUND)

        assertEquals(2.0, registry.counter("api.errors", "code", "not_found").count())
        assertEquals(0.0, registry.counter("api.errors", "code", "internal_error").count())
    }

    @Test
    fun `seeds are counted as new or duplicate`() {
        metrics.recordSeeds(SeedResponse(accepted = listOf("https://a.test/", "https://b.test/"), alreadySeen = listOf("https://c.test/")))

        assertEquals(2.0, registry.counter("api.seeds.result", "result", "new").count())
        assertEquals(1.0, registry.counter("api.seeds.result", "result", "duplicate").count())
    }

    @Test
    fun `stats are timed`() {
        assertEquals(7, metrics.timeStats { 7 })
        assertEquals(1, registry.timer("api.stats.duration").count())
    }
}
