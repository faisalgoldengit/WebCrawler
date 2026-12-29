package org.example.api.seeds

import org.example.api.SeedResponse
import org.example.data.RedisClient
import org.example.data.RedisKeys
import java.net.URI

/** Where POST /api/v1/seeds puts new start URLs. An interface so tests can use a fake. */
interface SeedQueue {
    /** [urls] are already validated and normalised (see [normalizeSeedUrl]). */
    suspend fun enqueue(urls: List<String>): SeedResponse
}

/**
 * Pushes seeds onto the same Redis list the crawler workers BRPOP from, so a running crawler
 * picks them up. We follow the crawler's own rule: mark a URL visited first and only push it if
 * it was new, so the same URL is never queued twice.
 */
class RedisSeedQueue(private val redis: RedisClient) : SeedQueue {
    override suspend fun enqueue(urls: List<String>): SeedResponse {
        val accepted = mutableListOf<String>()
        val alreadySeen = mutableListOf<String>()
        for (url in urls.distinct()) {
            if (redis.markVisitedIfNew(url)) {          // SADD visited:urls -> true if newly added
                redis.pushUrl(RedisKeys.QUEUE, url)     // LPUSH crawler:queue
                accepted += url
            } else {
                alreadySeen += url
            }
        }
        return SeedResponse(accepted, alreadySeen)
    }
}

/**
 * Returns a canonical form of [raw] (lower-case scheme/host, no #fragment), or null if it is not
 * an absolute http(s) URL with a host. Used by request validation and before enqueueing, so
 * "HTTPS://Example.com/a#top" and "https://example.com/a" count as the same seed.
 */
fun normalizeSeedUrl(raw: String): String? {
    val uri = try { URI(raw.trim()) } catch (e: Exception) { return null }
    val scheme = uri.scheme?.lowercase() ?: return null
    if (scheme != "http" && scheme != "https") return null
    val host = uri.host?.lowercase() ?: return null
    // Rebuild from the parts we keep. Raw (still %-encoded) path/query are used so nothing gets
    // decoded and re-encoded differently; the fragment and any user:password@ are left out.
    val port = if (uri.port == -1) "" else ":${uri.port}"
    val path = uri.rawPath.ifEmpty { "/" }
    val query = uri.rawQuery?.let { "?$it" } ?: ""
    return "$scheme://$host$port$path$query"
}
