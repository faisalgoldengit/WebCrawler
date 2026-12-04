// :api is a Ktor HTTP server that runs as its OWN process, separate from the crawler.
// They never call each other directly: they share state only through Postgres (crawled pages)
// and Redis (the crawl queue). Run it with:  ./gradlew :api:run
plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)   // generates JSON serializers for @Serializable DTOs
    application
}

dependencies {
    implementation(project(":core"))   // Config, DatabaseFactory (Hikari pool), RedisClient

    implementation(libs.ktor.server.core)
    implementation(libs.ktor.server.netty)                 // the HTTP engine
    implementation(libs.ktor.server.content.negotiation)   // picks a (de)serializer from Content-Type/Accept
    implementation(libs.ktor.serialization.kotlinx.json)   // ...and this is the JSON one
    implementation(libs.ktor.server.status.pages)          // maps exceptions -> JSON error responses
    implementation(libs.ktor.server.request.validation)    // validates request bodies after receive()
    implementation(libs.ktor.server.call.logging)          // logs one line per request
    runtimeOnly(libs.slf4j.simple)

    implementation("io.ktor:ktor-server-metrics-micrometer:3.6.0")// where those log lines go (stderr)

    testImplementation(kotlin("test"))
    testImplementation(libs.kotlinx.coroutines.test)             // runTest {} for suspend functions
    testImplementation(libs.ktor.server.test.host)              // testApplication { } in-memory server
    testImplementation(libs.ktor.client.content.negotiation)     // lets the test client send/parse JSON
    testImplementation(libs.testcontainers.postgresql)           // real Postgres for the SQL test
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.jedis)                               // raw Redis access in RedisSeedQueueTest
}

application {
    mainClass.set("org.example.api.ApplicationKt")
}

// Local-dev default so `./gradlew :api:run` and IntelliJ's ▶ next to main() both work without
// setting env vars by hand. A real DB_PASSWORD in the environment always wins.
tasks.withType<JavaExec>().configureEach {
    if (System.getenv("DB_PASSWORD") == null) {
        environment("DB_PASSWORD", "postgres")
    }
}
