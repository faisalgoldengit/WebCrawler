package org.example.api.seeds

import org.example.api.SeedResponse
import org.example.data.EnqueueStatus
import org.example.data.RedisClient
import org.example.data.normalizeUrl

/** Where POST /api/v1/seeds puts new start URLs. An interface so tests can use a fake. */
interface SeedQueue {
    /** [urls] are already validated and normalised (see [normalizeUrl]). */
    suspend fun enqueue(urls: List<String>): SeedResponse
}

/**
 * Seeds go through the same ENQUEUE script the crawler uses for links, after their hosts are added to the
 * crawl scope (crawler:allowed_hosts). A running crawler picks them up from their host frontiers. A URL already
 * in visited:urls is reported in alreadySeen and not queued again.
 */
class RedisSeedQueue(private val redis: RedisClient) : SeedQueue {
    override suspend fun enqueue(urls: List<String>): SeedResponse {
        val seeds = urls.distinct().map { requireNotNull(normalizeUrl(it)) { "seed was not validated: $it" } }
        val result = redis.seed(seeds)
        val (accepted, alreadySeen) = seeds.zip(result.statuses).partition { (_, status) -> status == EnqueueStatus.NEW }
        return SeedResponse(accepted.map { it.first.url }, alreadySeen.map { it.first.url })
    }
}
