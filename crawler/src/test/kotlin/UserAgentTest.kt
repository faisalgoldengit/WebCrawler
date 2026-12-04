package org.example

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.runBlocking
import org.example.data.RedisClient
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

// The production client (crawlerHttpClient) on a mock engine: every request it makes must carry our User-Agent.
@Testcontainers
class UserAgentTest {

    companion object {
        @Container @JvmStatic
        val container = redisContainer()

        lateinit var redis: RedisClient

        @BeforeAll @JvmStatic
        fun connect() {
            redis = RedisClient(container.host, container.getMappedPort(6379))
        }

        @AfterAll @JvmStatic
        fun close() = redis.close()
    }

    private val ua = "FaisalCrawler/1.0 (+https://github.com/faisalgoldengit/WebCrawler#about-the-crawler)"

    @Test
    fun `User-Agent is sent on the robots txt request and the page request`() = runBlocking {
        val engine = MockEngine { request ->
            if (request.url.encodedPath == "/robots.txt") {
                respond("User-agent: *\nAllow: /", HttpStatusCode.OK)
            } else {
                respond(SIMPLE_HTML, HttpStatusCode.OK, headersOf(HttpHeaders.ContentType, "text/html"))
            }
        }
        val client = crawlerHttpClient(engine, ua, requestTimeoutMs = 5_000)
        val robots = RobotsTxtService(redis, client, botName = "FaisalCrawler")

        val policy = robots.policyFor("https://ua-test.example/page", "ua-test.example") {}
        assertNotNull(policy)
        assertNotNull(HttpPageFetcher(client, testMetrics()).fetch("https://ua-test.example/page"))

        assertEquals(listOf("/robots.txt", "/page"), engine.requestHistory.map { it.url.encodedPath })
        engine.requestHistory.forEach { assertEquals(ua, it.headers[HttpHeaders.UserAgent], "on ${it.url}") }
    }
}
