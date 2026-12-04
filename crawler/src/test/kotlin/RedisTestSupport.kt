package org.example

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpStatusCode
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import org.example.crawler.metrics.CrawlerMetrics
import org.example.data.NormalizedUrl
import org.example.data.RedisClient
import org.example.data.normalizeUrl
import org.testcontainers.containers.GenericContainer

fun redisContainer() = GenericContainer<Nothing>("redis:7-alpine").apply { withExposedPorts(6379) }

fun testMetrics(registry: SimpleMeterRegistry = SimpleMeterRegistry()) = CrawlerMetrics(registry)

fun n(url: String): NormalizedUrl = normalizeUrl(url)!!

// Polls until the condition holds; fails the test after the timeout.
suspend fun eventually(timeoutMs: Long = 10_000, condition: () -> Boolean) = withTimeout(timeoutMs) {
    while (!condition()) delay(50)
}

// robots.txt served by a fake HTTP client: 404 (no robots.txt, so no rules and no crawl-delay) unless a body is given.
fun robotsClient(robotsTxt: String? = null) = HttpClient(MockEngine {
    if (robotsTxt == null) respond("", HttpStatusCode.NotFound) else respond(robotsTxt, HttpStatusCode.OK)
})

fun testRobots(redis: RedisClient, robotsTxt: String? = null, metrics: CrawlerMetrics? = null) =
    RobotsTxtService(redis, robotsClient(robotsTxt), botName = "TestBot", metrics = metrics)

const val SIMPLE_HTML = "<html><head><title>t</title></head><body>hello</body></html>"

fun testContext(
    redis: RedisClient,
    fetcher: PageFetcher,
    metrics: CrawlerMetrics,
    robots: RobotsTxtService = testRobots(redis, metrics = metrics),
    minCrawlDelayMs: Long = 200,
    maxCrawlDelayMs: Long = 30_000,
) = CrawlContext(redis, robots, fetcher, savePage = { _, _, _ -> }, metrics, minCrawlDelayMs, maxCrawlDelayMs)
