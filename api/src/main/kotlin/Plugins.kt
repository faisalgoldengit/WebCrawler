package org.example.api

import io.ktor.http.HttpStatusCode
import io.ktor.serialization.kotlinx.json.json
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCall
import io.ktor.server.application.install
import io.ktor.server.application.log
import io.ktor.server.metrics.micrometer.MicrometerMetrics
import io.ktor.server.plugins.BadRequestException
import io.ktor.server.plugins.UnsupportedMediaTypeException
import io.ktor.server.plugins.calllogging.CallLogging
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.plugins.requestvalidation.RequestValidation
import io.ktor.server.plugins.requestvalidation.RequestValidationException
import io.ktor.server.plugins.requestvalidation.ValidationResult
import io.ktor.server.plugins.statuspages.StatusPages
import io.ktor.server.request.httpMethod
import io.ktor.server.request.path
import io.ktor.server.response.respond
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import kotlinx.serialization.json.Json
import org.example.api.metrics.ApiMetrics
import org.example.data.normalizeUrl
import org.slf4j.event.Level
import java.time.Duration

// Ktor features are "plugins" installed on the Application. Each function below installs one,
// and apiModule() (Application.kt) calls them in order. Plugins run around every request, so
// routes stay focused on the actual work.

/** Limits for POST /api/v1/seeds bodies. */
const val MAX_SEEDS_PER_REQUEST = 100
const val MAX_URL_LENGTH = 2048

/**
 * Thrown by routes when a query parameter is missing or invalid (e.g. limit=abc).
 * StatusPages turns it into a 400 with an [ErrorResponse].
 */
class InvalidParameterException(val details: List<String>) : RuntimeException(details.joinToString("; "))

/** JSON in and out. kotlinx.serialization does the work; ContentNegotiation wires it to Ktor. */
fun Application.configureSerialization() {
    install(ContentNegotiation) {
        json(Json {
            ignoreUnknownKeys = true   // clients may send extra fields; don't reject them
            encodeDefaults = true      // always include fields like ErrorResponse.details, even when empty
        })
    }
}

/** One log line per request, e.g. "200 OK: GET /api/v1/search". */
fun Application.configureLogging() {
    install(CallLogging) {
        level = Level.INFO
        format { call ->
            "${call.response.status()}: ${call.request.httpMethod.value} ${call.request.path()}"
        }
    }
}

/**
 * Body validation. RequestValidation runs these checks automatically right after a route calls
 * call.receive<SeedRequest>(); if one returns Invalid, receive() throws RequestValidationException
 * (handled in [configureStatusPages]) and the route body never continues.
 */
fun Application.configureValidation() {
    install(RequestValidation) {
        validate<SeedRequest> { request ->
            val problems = buildList {
                if (request.urls.isEmpty()) add("urls must contain at least one URL")
                if (request.urls.size > MAX_SEEDS_PER_REQUEST) add("urls must contain at most $MAX_SEEDS_PER_REQUEST URLs")
                request.urls.forEachIndexed { i, url ->
                    when {
                        url.length > MAX_URL_LENGTH -> add("urls[$i] is longer than $MAX_URL_LENGTH characters")
                        normalizeUrl(url) == null -> add("urls[$i] is not an absolute http(s) URL: ${url.take(100)}")
                    }
                }
            }
            if (problems.isEmpty()) ValidationResult.Valid else ValidationResult.Invalid(problems)
        }
    }
}

/**
 * Turns exceptions and bare error statuses into a consistent JSON [ErrorResponse], so clients
 * never get an HTML error page or an empty body. Ktor picks the most specific matching handler.
 */
fun Application.configureStatusPages(metrics: ApiMetrics) {
    // Every error answer goes through here, so the api.errors{code} tag and the body's `error` always agree.
    suspend fun ApplicationCall.respondError(
        status: HttpStatusCode, code: ApiMetrics.ErrorCode, message: String, details: List<String> = emptyList(),
    ) {
        metrics.recordError(code)
        respond(status, ErrorResponse(code.code, message, details))
    }

    install(StatusPages) {
        // A body failed the checks in configureValidation().
        exception<RequestValidationException> { call, cause ->
            call.respondError(HttpStatusCode.BadRequest, ApiMetrics.ErrorCode.VALIDATION_FAILED, "Request body is invalid", cause.reasons)
        }
        // A query parameter was missing or malformed (thrown by our routes).
        exception<InvalidParameterException> { call, cause ->
            call.respondError(HttpStatusCode.BadRequest, ApiMetrics.ErrorCode.INVALID_PARAMETER, "Invalid query parameter", cause.details)
        }
        // Body wasn't valid JSON / didn't match the expected shape (thrown by call.receive()).
        exception<BadRequestException> { call, _ ->
            call.respondError(HttpStatusCode.BadRequest, ApiMetrics.ErrorCode.BAD_REQUEST, "Malformed request body")
        }
        // Body sent with a Content-Type we can't read (e.g. text/plain instead of application/json).
        exception<UnsupportedMediaTypeException> { call, _ ->
            call.respondError(HttpStatusCode.UnsupportedMediaType, ApiMetrics.ErrorCode.UNSUPPORTED_MEDIA_TYPE, "Send the body as application/json")
        }
        // Anything else is a bug or an outage (DB/Redis down). Log the details for us, but don't
        // leak stack traces or SQL errors to the client.
        exception<Throwable> { call, cause ->
            call.application.log.error("Unhandled error on ${call.request.httpMethod.value} ${call.request.path()}", cause)
            call.respondError(HttpStatusCode.InternalServerError, ApiMetrics.ErrorCode.INTERNAL_ERROR, "Something went wrong")
        }
        // No route matched the path / method: answer in JSON instead of an empty 404/405.
        status(HttpStatusCode.NotFound) { call, status ->
            call.respondError(status, ApiMetrics.ErrorCode.NOT_FOUND, "No such endpoint: ${call.request.path()}")
        }
        status(HttpStatusCode.MethodNotAllowed) { call, status ->
            call.respondError(status, ApiMetrics.ErrorCode.METHOD_NOT_ALLOWED, "${call.request.httpMethod.value} is not allowed on ${call.request.path()}")
        }
    }
}

fun Application.configureMonitoring(meterRegistry: PrometheusMeterRegistry) {
    install(MicrometerMetrics) {
        registry = meterRegistry
        distributionStatisticConfig = DistributionStatisticConfig.Builder()
            .percentilesHistogram(true)
            .minimumExpectedValue(Duration.ofMillis(1).toNanos().toDouble())
            .maximumExpectedValue(Duration.ofSeconds(10).toNanos().toDouble())
            .build()
    }
}
