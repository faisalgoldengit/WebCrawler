package org.example.api

import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.Parameters
import io.ktor.server.application.Application
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.route
import io.ktor.server.routing.routing
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import org.example.api.metrics.ApiMetrics
import org.example.api.search.SearchRepository
import org.example.api.seeds.SeedQueue
import org.example.data.normalizeUrl
import org.example.api.stats.StatsRepository

const val DEFAULT_LIMIT = 10
const val MAX_LIMIT = 100
const val MAX_QUERY_LENGTH = 500

/**
 * All HTTP endpoints. Routes only talk to the three interfaces passed in, never to Postgres or
 * Redis directly, which is what lets the tests swap in fakes.
 */
fun Application.configureRouting(
    searchRepository: SearchRepository,
    statsRepository: StatsRepository,
    seedQueue: SeedQueue,
    meterRegistry: PrometheusMeterRegistry,
    apiMetrics: ApiMetrics,
) {
    routing {
        // Liveness check for load balancers / Docker. Deliberately touches no database, so it
        // answers "is the process up?" and stays fast even if Postgres is slow.
        get("/health") {
            call.respond(HealthResponse(status = "UP"))
        }

        get("/metrics") {
            call.respondText(meterRegistry.scrape(), ContentType.parse("text/plain; version=0.0.4; charset=utf-8"))
        }

        route("/api/v1") {
            // GET /api/v1/search?q=love&limit=10&offset=0
            get("/search") {
                val params = parseSearchParams(call.request.queryParameters)
                val page = searchRepository.search(params.query, params.limit, params.offset)
                call.respond(
                    SearchResponse(
                        query = params.query,
                        total = page.total,
                        limit = params.limit,
                        offset = params.offset,
                        results = page.hits,
                    )
                )
            }

            // GET /api/v1/stats
            get("/stats") {
                call.respond(apiMetrics.timeStats { statsRepository.stats() })
            }

            // POST /api/v1/seeds  {"urls": ["https://..."]}
            post("/seeds") {
                // receive() parses the JSON body and runs the SeedRequest validator from
                // configureValidation(); if either fails, StatusPages sends a 400 for us.
                val request = call.receive<SeedRequest>()
                // Safe to use !!: validation already rejected every URL that normalises to null.
                val urls = request.urls.map { normalizeUrl(it)!!.url }
                val result = seedQueue.enqueue(urls)
                apiMetrics.recordSeeds(result)
                // 202 Accepted = "queued for processing", not "done": the crawler fetches them later.
                call.respond(HttpStatusCode.Accepted, result)
            }
        }
    }
}

data class SearchParams(val query: String, val limit: Int, val offset: Int)

/**
 * Reads and checks q/limit/offset. Collects every problem (instead of stopping at the first) so a
 * client sees all mistakes in one response, then throws [InvalidParameterException] -> 400.
 */
fun parseSearchParams(params: Parameters): SearchParams {
    val problems = mutableListOf<String>()

    val query = params["q"]?.trim().orEmpty()
    if (query.isEmpty()) problems += "q is required"
    else if (query.length > MAX_QUERY_LENGTH) problems += "q must be at most $MAX_QUERY_LENGTH characters"

    // Optional integer parameter: absent -> default; present but not an int / out of range -> problem.
    fun intParam(name: String, default: Int, isValid: (Int) -> Boolean, rule: String): Int {
        val raw = params[name] ?: return default
        val value = raw.toIntOrNull()
        if (value == null || !isValid(value)) {
            problems += "$name $rule"
            return default
        }
        return value
    }

    val limit = intParam("limit", DEFAULT_LIMIT, { it in 1..MAX_LIMIT }, "must be an integer between 1 and $MAX_LIMIT")
    val offset = intParam("offset", 0, { it >= 0 }, "must be an integer >= 0")

    if (problems.isNotEmpty()) throw InvalidParameterException(problems)
    return SearchParams(query, limit, offset)
}
