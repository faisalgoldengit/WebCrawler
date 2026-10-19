package org.example

import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsText
import org.example.data.RedisClient
import org.example.data.RobotPolicy
import org.example.data.RobotTXTparser

class RobotsTxtService(
    private val redis: RedisClient,
    private val httpClient: HttpClient, // your Ktor/OkHttp client
    private val userAgent: String = "MyCrawlerBot"
) {
    private val parser = RobotTXTparser()

    suspend fun isAllowed(url: String): Boolean {
        val uri = java.net.URI(url)
        val domain = uri.host
        val path = uri.rawPath.ifEmpty { "/" } + (uri.rawQuery?.let { "?$it" } ?: "")

        val content = redis.getCachedRobotsTxt(domain) ?: fetchAndCache(domain)
        if(content==null) return true

        return content.isPathAllowed(path)
    }

    suspend fun getCrawlDelayMs(domain: String): Long? {
        val content = redis.getCachedRobotsTxt(domain) ?: fetchAndCache(domain)

        return content?.crawlDelayMs?:500L
    }

    private suspend fun fetchAndCache(domain: String): RobotPolicy? {
        val content = try {
            val resp = httpClient.get("https://$domain/robots.txt")
            when (resp.status.value) {
                in 200..299 -> resp.bodyAsText()
                in 400..499 -> ""          // 4xx -> no robots.txt -> allow everything
                else -> null                // 5xx / network error -> handled below
            }
        } catch (e: Exception) {
            null
        }

        // On server error / timeout, spec says: be conservative.
        // Common practice: treat as temporarily disallowed with a SHORT TTL, so you retry soon
        // rather than caching "allow all" for 24h based on a fluke.
        val policy = parser.parse(content?:"",userAgent)
        return if (content != null) {
            redis.cacheRobotsTxt(domain, policy, ttl = 86400)
            policy
        } else {
            redis.cacheRobotsTxt(domain, null, ttl = 300) // short TTL retry
            null
        }
    }
}