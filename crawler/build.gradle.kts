// :crawler is the runnable crawler process. Run it with:  ./gradlew :crawler:run
plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)
    application
}

dependencies {
    // Config, RedisClient, DatabaseFactory, PageRepository, robots.txt models all live in :core.
    implementation(project(":core"))

    implementation(libs.ktor.client.core)
    implementation(libs.ktor.client.cio)
    implementation(libs.okhttp)          // only used for HttpUrl-based URL normalisation
    implementation(libs.jsoup)
    runtimeOnly(libs.slf4j.simple)       // logger backend for Flyway/Hikari/Jedis/Ktor

    testImplementation(kotlin("test"))
    testImplementation(libs.kotlinx.coroutines.test)   // runTest {} for suspend functions
    testImplementation(libs.ktor.client.mock)          // fake HTTP server
    testImplementation(libs.testcontainers.junit)      // real Redis in Docker (GenericContainer)
    testImplementation(libs.jedis)                     // raw Redis access for assertions
}

application {
    mainClass.set("org.example.MainKt")
}
