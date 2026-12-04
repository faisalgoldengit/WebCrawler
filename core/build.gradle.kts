// :core is a library (no main function) shared by the crawler and the API.
// `java-library` gives us the `api(...)` configuration: dependencies declared with `api` are
// also visible to modules that depend on :core (because they appear in :core's public types),
// while `implementation` ones stay internal to :core.
plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)
    `java-library`
}

dependencies {
    // Exposed's Database type is part of DatabaseFactory's public API, so expose it to dependents.
    api(libs.exposed.core)
    api(libs.exposed.jdbc)
    api(libs.exposed.java.time)
    // RobotPolicy/RobotsRule are @Serializable and RedisClient functions are `suspend`.
    api(libs.kotlinx.serialization.json)
    api(libs.kotlinx.coroutines.core)
    // HikariDataSource is a public type of DatabaseFactory (used by the API's search repository).
    api(libs.hikaricp)
    // BOM = one version number for every Micrometer artifact
    api(platform("io.micrometer:micrometer-bom:1.17.1"))
    // The API: Counter, Timer, Gauge, MeterRegistry, binders
    api("io.micrometer:micrometer-core")
    // PrometheusMeterRegistry and the /metrics text format
    api("io.micrometer:micrometer-registry-prometheus")
    implementation(libs.jedis)
    implementation(libs.okhttp)            // HttpUrl: the single URL normaliser
    implementation(libs.postgresql)        // JDBC driver
    implementation(libs.flyway.core)
    implementation(libs.flyway.postgresql)

    testImplementation(kotlin("test"))
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.testcontainers.postgresql)   // real Postgres in Docker
    testImplementation(libs.testcontainers.junit)
    testRuntimeOnly(libs.slf4j.simple)
}
