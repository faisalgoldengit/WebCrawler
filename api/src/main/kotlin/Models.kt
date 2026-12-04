package org.example.api

import kotlinx.serialization.Serializable

// Request/response bodies of the HTTP API. @Serializable makes the kotlinx.serialization compiler
// plugin generate JSON (de)serializers for them, which ContentNegotiation then uses automatically
// whenever a route calls call.receive<T>() or call.respond(value).

@Serializable
data class HealthResponse(val status: String)

/** One matching page. `snippet` is a short excerpt of the content with the matched words highlighted. */
@Serializable
data class SearchHit(
    val url: String,
    val title: String,
    val snippet: String,
    val rank: Double,   // Postgres ts_rank score; higher = more relevant
)

/** A page of search results. `total` is the number of matches ignoring limit/offset (for pagination). */
@Serializable
data class SearchResponse(
    val query: String,
    val total: Long,
    val limit: Int,
    val offset: Int,
    val results: List<SearchHit>,
)

@Serializable
data class StatsResponse(
    val pagesIndexed: Long,   // rows in the Postgres `pages` table
    val queueLength: Long,    // URLs waiting across all host frontiers (crawler:frontier:size)
    val visitedUrls: Long,    // URLs the crawler has ever seen (Redis set)
)

/** Body of POST /api/v1/seeds, e.g. {"urls": ["https://quotes.toscrape.com/page/2/"]} */
@Serializable
data class SeedRequest(val urls: List<String>)

/**
 * Result of seeding. `accepted` were pushed to the queue; `alreadySeen` were skipped because
 * the crawler has visited (or already queued) them before.
 */
@Serializable
data class SeedResponse(
    val accepted: List<String>,
    val alreadySeen: List<String>,
)

/**
 * The single JSON shape for every error the API returns, produced by StatusPages.
 * Example: {"error":"bad_request","message":"Invalid request","details":["urls must not be empty"]}
 */
@Serializable
data class ErrorResponse(
    val error: String,                       // stable, machine-readable code
    val message: String,                     // human-readable explanation
    val details: List<String> = emptyList(), // e.g. one entry per failed validation rule
)
