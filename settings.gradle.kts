plugins {
    // 0.8.0 is incompatible with Gradle 9 (references removed JvmVendorSpec.IBM_SEMERU)
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}
rootProject.name = "WebCrawler"

// Multi-module layout:
//   :core    -> shared code: config, models, Postgres access (Exposed/Flyway/Hikari), Redis client
//   :crawler -> the crawler process (workers, fetching, parsing); depends on :core
//   :api     -> Ktor HTTP server exposing search/stats/seeding; a separate process, depends on :core
include("core", "crawler", "api")
