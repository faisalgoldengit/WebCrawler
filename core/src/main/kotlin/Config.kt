package org.example

import org.example.data.NormalizedUrl
import org.example.data.normalizeUrl

// src/main/kotlin/Config.kt
data class Config(
    val dbUrl: String,
    val dbUser: String,
    val dbPassword: String,
    val redisHost: String,
    val redisPort: Int,
    val seedUrls: List<NormalizedUrl>,  // SEED_URLS (comma-separated) or SEED_URL; their hosts are the crawl scope
    val maxPages: Int,                  // URLs claimed across all instances before workers stop
    val workers: Int,
    val userAgent: String,              // sent on every request; its product token is matched against robots.txt
    val instanceId: String,             // "<hostname>-<pid>-<random>" unless INSTANCE_ID is set; owns the processing lists
    val heartbeatTtlMs: Long,           // instance is considered dead this long after its last heartbeat
    val heartbeatIntervalMs: Long,      // must be below heartbeatTtlMs
    val reaperIntervalMs: Long,
    val maxAttempts: Int,               // recoveries before a URL is dead-lettered
    val minCrawlDelayMs: Long,          // gap between two requests to one host when robots.txt sets none (and the floor)
    val maxCrawlDelayMs: Long,          // cap on a robots.txt Crawl-delay
    val requestTimeoutMs: Long,
    val domainHoldMs: Long,             // how long a claim holds its host; covers a robots.txt fetch + a page fetch
    val claimMaxWaitMs: Long,           // longest sleep between two claims
    val idleExitMs: Long,               // a worker stops after this long with nothing at all to crawl
) {
    // Product token of the User-Agent ("FaisalCrawler"); the name site owners put in robots.txt.
    val botName: String get() = userAgent.substringBefore('/').trim()

    companion object {
        // "Name/version (+http...)": a product token robots.txt can name, and a URL explaining the bot.
        private val USER_AGENT_SHAPE = Regex("""[A-Za-z0-9._-]+/[A-Za-z0-9._-]+ \(\+https?://\S+\)""")

        private fun env(name: String, default: String? = null): String =
            System.getenv(name) ?: default
            ?: error("Missing required environment variable: $name")

        fun fromEnv(): Config {
            val requestTimeoutMs = env("REQUEST_TIMEOUT_MS", "15000").toLong()
            val rawSeeds = (System.getenv("SEED_URLS") ?: env("SEED_URL", "https://quotes.toscrape.com/"))
                .split(',').map { it.trim() }.filter { it.isNotEmpty() }
            val seeds = rawSeeds.map { raw ->
                requireNotNull(normalizeUrl(raw)) { "SEED_URLS: '$raw' is not an absolute http(s) URL" }
            }

            return Config(
                dbUrl      = env("DB_URL", "jdbc:postgresql://localhost:5432/crawler"),
                dbUser     = env("DB_USER", "postgres"),
//                dbPassword = env("DB_PASSWORD"),                         // no default: must be set
                dbPassword = env("DB_PASSWORD", "postgres"),
                redisHost  = env("REDIS_HOST", "localhost"),
                redisPort  = env("REDIS_PORT", "6379").toInt(),
                seedUrls   = seeds,
                maxPages   = env("MAX_PAGES", "5000").toInt(),
                workers    = env("WORKERS", "100").toInt(),
                userAgent  = env("USER_AGENT", "FaisalCrawler/1.0 (+https://github.com/faisalgoldengit/WebCrawler#about-the-crawler)"),
                instanceId = System.getenv("INSTANCE_ID") ?: defaultInstanceId(),
                heartbeatTtlMs      = env("HEARTBEAT_TTL_MS", "30000").toLong(),
                heartbeatIntervalMs = env("HEARTBEAT_INTERVAL_MS", "10000").toLong(),
                reaperIntervalMs    = env("REAPER_INTERVAL_MS", "30000").toLong(),
                maxAttempts         = env("MAX_ATTEMPTS", "3").toInt(),
                minCrawlDelayMs     = env("MIN_CRAWL_DELAY_MS", "500").toLong(),
                maxCrawlDelayMs     = env("MAX_CRAWL_DELAY_MS", "30000").toLong(),
                requestTimeoutMs    = requestTimeoutMs,
                domainHoldMs        = env("DOMAIN_HOLD_MS", (2 * requestTimeoutMs + 5_000).toString()).toLong(),
                claimMaxWaitMs      = env("CLAIM_MAX_WAIT_MS", "1000").toLong(),
                idleExitMs          = env("IDLE_EXIT_MS", "60000").toLong(),
            ).also { it.validate() }
        }

        // A restarted container often keeps its hostname and pid (1), so the random part guarantees a new
        // process never reuses a dead instance's id (and so never adopts its processing lists or heartbeat).
        private fun defaultInstanceId(): String {
            val host = try { java.net.InetAddress.getLocalHost().hostName } catch (e: Exception) { "unknown" }
            val suffix = java.util.UUID.randomUUID().toString().replace("-", "").take(8)
            return "$host-${ProcessHandle.current().pid()}-$suffix"
        }
    }

    private fun validate() {
        require(USER_AGENT_SHAPE.matches(userAgent)) {
            "USER_AGENT must look like \"Name/version (+http...)\" (was \"$userAgent\")"
        }
        require(seedUrls.isNotEmpty()) { "SEED_URLS must contain at least one URL" }
        require(workers > 0) { "WORKERS must be > 0 (was $workers)" }
        require(maxPages > 0) { "MAX_PAGES must be > 0 (was $maxPages)" }
        require(maxAttempts > 0) { "MAX_ATTEMPTS must be > 0 (was $maxAttempts)" }
        require(heartbeatIntervalMs in 1 until heartbeatTtlMs) {
            "HEARTBEAT_INTERVAL_MS ($heartbeatIntervalMs) must be > 0 and below HEARTBEAT_TTL_MS ($heartbeatTtlMs)"
        }
        require(reaperIntervalMs > 0) { "REAPER_INTERVAL_MS must be > 0 (was $reaperIntervalMs)" }
        require(minCrawlDelayMs >= 0) { "MIN_CRAWL_DELAY_MS must be >= 0 (was $minCrawlDelayMs)" }
        require(maxCrawlDelayMs >= minCrawlDelayMs) {
            "MAX_CRAWL_DELAY_MS ($maxCrawlDelayMs) must be >= MIN_CRAWL_DELAY_MS ($minCrawlDelayMs)"
        }
        require(requestTimeoutMs > 0) { "REQUEST_TIMEOUT_MS must be > 0 (was $requestTimeoutMs)" }
        require(domainHoldMs > requestTimeoutMs) {
            "DOMAIN_HOLD_MS ($domainHoldMs) must be above REQUEST_TIMEOUT_MS ($requestTimeoutMs), or a slow fetch outlives its hold"
        }
        require(claimMaxWaitMs >= 20) { "CLAIM_MAX_WAIT_MS must be >= 20 (was $claimMaxWaitMs)" }
        require(idleExitMs > 0) { "IDLE_EXIT_MS must be > 0 (was $idleExitMs)" }
    }
}
