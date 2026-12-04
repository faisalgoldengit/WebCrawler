package org.example.api.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.example.api.SeedResponse
import org.example.metrics.timeBlock

// Rules for every meter here:
//   - Tags only from small fixed sets (the ErrorResponse codes, new/duplicate). Never a path or a URL.
//   - Lowercase dot-separated names in base units (exported as _seconds, _total).
//   - Every meter has a description and is registered in this constructor, so /metrics lists it at zero.
class ApiMetrics(registry: MeterRegistry) {

    // Every `error` value StatusPages can answer with.
    enum class ErrorCode(val code: String) {
        VALIDATION_FAILED("validation_failed"),
        INVALID_PARAMETER("invalid_parameter"),
        BAD_REQUEST("bad_request"),
        UNSUPPORTED_MEDIA_TYPE("unsupported_media_type"),
        INTERNAL_ERROR("internal_error"),
        NOT_FOUND("not_found"),
        METHOD_NOT_ALLOWED("method_not_allowed"),
    }

    private val errors = ErrorCode.entries.associateWith { code ->
        Counter.builder("api.errors")
            .description("Error responses, by ErrorResponse code")
            .tag("code", code.code)
            .register(registry)
    }

    private val seeds = listOf("new", "duplicate").associateWith { result ->
        Counter.builder("api.seeds.result")
            .description("Seed URLs posted to /api/v1/seeds: queued, or already seen")
            .tag("result", result)
            .register(registry)
    }

    @PublishedApi
    internal val statsTimer: Timer = Timer.builder("api.stats.duration")
        .description("Time to build GET /api/v1/stats (count(*) on pages plus the Redis reads)")
        .register(registry)

    fun recordError(code: ErrorCode) = errors.getValue(code).increment()

    fun recordSeeds(response: SeedResponse) {
        seeds.getValue("new").increment(response.accepted.size.toDouble())
        seeds.getValue("duplicate").increment(response.alreadySeen.size.toDouble())
    }

    inline fun <T> timeStats(block: () -> T): T = statsTimer.timeBlock(block)
}
