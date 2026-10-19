package org.example.api.stats

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.example.api.StatsResponse
import org.example.data.RedisClient
import org.example.data.RedisKeys
import javax.sql.DataSource

/** Crawl progress numbers for GET /api/v1/stats. An interface so tests can use a fake. */
interface StatsRepository {
    suspend fun stats(): StatsResponse
}

/** Reads page count from Postgres and queue/visited sizes from Redis. */
class CrawlerStatsRepository(
    private val dataSource: DataSource,   // shared HikariCP pool
    private val redis: RedisClient,
) : StatsRepository {

    override suspend fun stats(): StatsResponse = StatsResponse(
        pagesIndexed = countPages(),
        queueLength = redis.queueSize(RedisKeys.QUEUE),   // RedisClient already switches to Dispatchers.IO
        visitedUrls = redis.VisitedSize(),
    )

    private suspend fun countPages(): Long = withContext(Dispatchers.IO) {   // blocking JDBC -> IO threads
        dataSource.connection.use { conn ->
            conn.prepareStatement("SELECT count(*) FROM pages").use { stmt ->
                stmt.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else 0L }
            }
        }
    }
}
