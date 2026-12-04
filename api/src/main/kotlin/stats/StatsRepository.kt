package org.example.api.stats

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.example.api.HostQueueResponse
import org.example.api.StatsResponse
import org.example.data.RedisClient
import javax.sql.DataSource

/** Crawl progress numbers for GET /api/v1/stats. An interface so tests can use a fake. */
interface StatsRepository {
    suspend fun stats(): StatsResponse
}

/** Reads the page count from Postgres and the frontier numbers from Redis (see RedisClient's stats functions). */
class CrawlerStatsRepository(
    private val dataSource: DataSource,   // shared HikariCP pool
    private val redis: RedisClient,
) : StatsRepository {

    override suspend fun stats(): StatsResponse {
        val frontier = redis.frontierSnapshot()
        val top = redis.topHosts(limit = 10, maxHosts = 1_000)
        return StatsResponse(
            pagesIndexed = countPages(),
            queueLength = frontier.frontierSize,
            visitedUrls = frontier.visitedUrls,
            frontierSize = frontier.frontierSize,
            hostsTracked = frontier.hostsTracked,
            hostsHeld = frontier.hostsHeld,
            claimed = frontier.claimed,
            deadLettered = frontier.deadLettered,
            inflight = redis.inflightTotal(),
            liveInstances = redis.liveInstances(),
            topHosts = top.hosts.map { HostQueueResponse(it.host, it.queued) },
            topHostsTruncated = top.truncated,
        )
    }

    private suspend fun countPages(): Long = withContext(Dispatchers.IO) {   // blocking JDBC -> IO threads
        dataSource.connection.use { conn ->
            conn.prepareStatement("SELECT count(*) FROM pages").use { stmt ->
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else 0L }
            }
        }
    }
}
