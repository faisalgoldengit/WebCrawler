package org.example.api

import org.example.Config

/**
 * Everything the API process needs to start, read from environment variables.
 *
 * Database and Redis settings reuse the crawler's [Config.fromEnv] (same variable names:
 * DB_URL, DB_USER, DB_PASSWORD, REDIS_HOST, REDIS_PORT), so both processes can be pointed at the
 * same Postgres/Redis with one set of env vars. The API adds its own HTTP settings on top.
 *
 * | Variable      | Default                                     |
 * |---------------|---------------------------------------------|
 * | API_HOST      | 0.0.0.0 (listen on all interfaces)          |
 * | API_PORT      | 8080                                        |
 * | DB_URL        | jdbc:postgresql://localhost:5432/crawler    |
 * | DB_USER       | postgres                                    |
 * | DB_PASSWORD   | (required, no default)                      |
 * | DB_POOL_SIZE  | 10 (max HikariCP connections for the API)   |
 * | REDIS_HOST    | localhost                                   |
 * | REDIS_PORT    | 6379                                        |
 */
data class ApiConfig(
    val host: String,
    val port: Int,
    val dbPoolSize: Int,
    val shared: Config,   // DB + Redis settings shared with the crawler
) {
    companion object {
        fun fromEnv(env: (String) -> String? = System::getenv) = ApiConfig(
            host = env("API_HOST") ?: "0.0.0.0",
            port = env("API_PORT")?.toInt() ?: 8080,
            dbPoolSize = env("DB_POOL_SIZE")?.toInt() ?: 10,
            shared = Config.fromEnv(),
        )
    }
}
