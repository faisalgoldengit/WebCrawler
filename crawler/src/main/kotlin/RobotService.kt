package org.example

import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsText
import org.example.data.RedisClient
import org.example.data.RobotPolicy
import org.example.data.RobotTXTparser
import org.example.data.robotsTxtUrl
import org.example.crawler.metrics.CrawlerMetrics
import org.example.crawler.metrics.RobotsSource
import kotlin.coroutines.cancellation.CancellationException

class RobotsTxtService(
    private val redis: RedisClient,
    private val httpClient: HttpClient,
    private val botName: String,        // product token matched against robots.txt groups
    private val metrics: CrawlerMetrics? = null,  // counts lookups by source (lru, redis, fetched)
    private val maxCachedHosts: Int = 1_000,
) {
    private val parser = RobotTXTparser()

    private class Entry(val policy: RobotPolicy?, val expiresAtMs: Long)

    // In-process LRU of parsed policies in front of the Redis cache; entries expire with the Redis entry they
    // came from, so a policy is never used longer here than it would be from Redis.
    private val cache = object : LinkedHashMap<String, Entry>(16, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Entry>) = size > maxCachedHosts
    }

    // Policy for the URL's host: LRU, then Redis, then robots.txt over HTTP. Call it only while holding the host's
    // slot: the robots.txt fetch is a request to that host. onRequest runs just before that request, so the caller
    // knows whether its slot touched the host. null = robots.txt could not be fetched (5xx / network error).
    suspend fun policyFor(url: String, host: String, onRequest: () -> Unit): RobotPolicy? {
        val now = System.currentTimeMillis()
        synchronized(cache) { cache[host] }?.takeIf { it.expiresAtMs > now }?.let {
            metrics?.recordRobotsLookup(RobotsSource.LRU)
            return it.policy
        }

        val cached = redis.getCachedRobots(host)
        metrics?.recordRobotsLookup(if (cached != null) RobotsSource.REDIS else RobotsSource.FETCHED)
        val entry = cached?.let { Entry(it.policy, now + it.ttlMs) }
            ?: fetchAndCache(url, host, onRequest, now)
        synchronized(cache) { cache[host] = entry }
        return entry.policy
    }

    // No policy (robots.txt unavailable) allows everything, as before.
    fun isAllowed(policy: RobotPolicy?, url: String): Boolean {
        if (policy == null) return true
        val uri = java.net.URI(url)
        val path = uri.rawPath.ifEmpty { "/" } + (uri.rawQuery?.let { "?$it" } ?: "")
        return policy.isPathAllowed(path)
    }

    private suspend fun fetchAndCache(url: String, host: String, onRequest: () -> Unit, now: Long): Entry {
        onRequest()
        val content = try {
            val resp = httpClient.get(robotsTxtUrl(url) ?: "https://$host/robots.txt")
            when (resp.status.value) {
                in 200..299 -> resp.bodyAsText()
                in 400..499 -> ""          // 4xx -> no robots.txt -> allow everything
                else -> null                // 5xx -> handled below
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            null
        }

        // On server error / timeout, spec says: be conservative.
        // Common practice: treat as temporarily disallowed with a SHORT TTL, so you retry soon
        // rather than caching "allow all" for 24h based on a fluke.
        return if (content != null) {
            val policy = parser.parse(content, botName)
            redis.cacheRobotsTxt(host, policy, ttl = 86400)
            Entry(policy, now + 86_400_000)
        } else {
            redis.cacheRobotsTxt(host, null, ttl = 300) // short TTL retry
            Entry(null, now + 300_000)
        }
    }
}
