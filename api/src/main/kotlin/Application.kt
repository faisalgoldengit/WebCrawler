package org.example.api

import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationStopped
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import org.example.api.search.PostgresSearchRepository
import org.example.api.search.SearchRepository
import org.example.api.seeds.RedisSeedQueue
import org.example.api.seeds.SeedQueue
import org.example.api.stats.CrawlerStatsRepository
import org.example.api.stats.StatsRepository
import org.example.data.RedisClient
import org.example.data.db.DatabaseFactory

/**
 * Entry point of the API process (separate from the crawler process).
 *
 * This is the only place that creates real infrastructure (DB pool, Redis pool). Everything is
 * then handed to [apiModule] as plain constructor-style arguments ("dependency injection by hand").
 */
fun main() {
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Kolkata"))
    val config = ApiConfig.fromEnv()

    // One HikariCP pool for the whole API process; every request borrows from it.
    // init() also runs Flyway migrations, so the `pages` table exists even if the API starts
    // before the crawler ever has.
    DatabaseFactory.init(config.shared.dbUrl, config.shared.dbUser, config.shared.dbPassword, maxPool = config.dbPoolSize)
    val dataSource = DatabaseFactory.dataSource
    val redis = RedisClient(config.shared.redisHost, config.shared.redisPort)

    embeddedServer(Netty, port = config.port, host = config.host) {
        apiModule(
            searchRepository = PostgresSearchRepository(dataSource),
            statsRepository = CrawlerStatsRepository(dataSource, redis),
            seedQueue = RedisSeedQueue(redis),
        )
        // Ktor stops the server on Ctrl+C / SIGTERM; when it has, release the pools.
        monitor.subscribe(ApplicationStopped) {
            redis.close()
            DatabaseFactory.close()
        }
    }.start(wait = true)   // blocks the main thread until the server stops
}

/**
 * Builds the whole HTTP application: plugins first, then routes.
 *
 * It receives its dependencies instead of creating them, so:
 *  - production (main above) passes Postgres/Redis implementations;
 *  - tests pass in-memory fakes via testApplication { application { apiModule(fakes...) } }.
 */
fun Application.apiModule(
    searchRepository: SearchRepository,
    statsRepository: StatsRepository,
    seedQueue: SeedQueue,
) {
    configureSerialization()
    configureLogging()
    configureValidation()
    configureStatusPages()
    configureRouting(searchRepository, statsRepository, seedQueue)
}
