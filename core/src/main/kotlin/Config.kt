package org.example

// src/main/kotlin/Config.kt
data class Config(
    val dbUrl: String,
    val dbUser: String,
    val dbPassword: String,
    val redisHost: String,
    val redisPort: Int,
    val seedUrl: String,
    val maxPages: Int,
    val workers: Int,
    val userAgent: String,
) {
    companion object {
        private fun env(name: String, default: String? = null): String =
            System.getenv(name) ?: default
            ?: error("Missing required environment variable: $name")

        fun fromEnv() = Config(
            dbUrl      = env("DB_URL", "jdbc:postgresql://localhost:5432/crawler"),
            dbUser     = env("DB_USER", "postgres"),
//            dbPassword = env("DB_PASSWORD"),                         // no default: must be set
            dbPassword = env("DB_PASSWORD", "postgres"),
            redisHost  = env("REDIS_HOST", "localhost"),
            redisPort  = env("REDIS_PORT", "6379").toInt(),
            seedUrl    = env("SEED_URL", "https://quotes.toscrape.com/"),
            maxPages   = env("MAX_PAGES", "5000").toInt(),
            workers    = env("WORKERS", "100").toInt(),
            userAgent  = env("USER_AGENT", "FaisalCrawler/1.0 (+https://github.com/faisalgoldengit/WebCrawler)"),
        )
    }
}