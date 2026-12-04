package org.example.api.metrics

import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.contentType
import io.ktor.server.testing.testApplication
import org.example.api.FakeSearchRepository
import org.example.api.FakeSeedQueue
import org.example.api.FakeStatsRepository
import org.example.api.apiModule
import org.example.data.RedisClient
import org.example.metrics.createMeterRegistry
import kotlin.test.Test
import kotlin.test.assertTrue

// The API's registry wired as in main: /metrics lists every API, search, HTTP, Redis pool and JVM meter,
// and requests move api.errors / api.seeds.result / api.stats.duration.
class ApiScrapeTest {

    @Test
    fun `scrape lists every meter and requests move them`() = testApplication {
        val registry = createMeterRegistry("webcrawler-api")
        val redis = RedisClient("localhost", 1, registry = registry)   // pool meters only; never used
        val searchMetrics = SearchMetrics(registry)
        application {
            apiModule(MeasuredSearchRepository(FakeSearchRepository(), searchMetrics), FakeStatsRepository(), FakeSeedQueue(), registry)
        }

        client.get("/no-such-endpoint")
        client.get("/api/v1/stats")
        client.get("/api/v1/search?q=nothing")
        client.post("/api/v1/seeds") {
            contentType(ContentType.Application.Json)
            setBody("""{"urls":["https://a.test/"]}""")
        }
        val scrape = client.get("/metrics").bodyAsText()

        val expected = listOf(
            "api_errors_total", "api_seeds_result_total", "api_stats_duration_seconds_bucket",
            "search_db_count_seconds_bucket", "search_db_hits_seconds_bucket", "search_matches_bucket",
            "search_results_empty_total", "ktor_http_server_requests_seconds_bucket",
            "redis_pool_active", "redis_pool_idle", "redis_pool_waiters", "crawler_redis_script_duration_seconds_bucket",
            "jvm_memory_used_bytes", "jvm_threads_live_threads", "process_cpu_usage", "process_uptime_seconds",
        )
        val missing = expected.filter { "\n$it{" !in scrape }
        assertTrue(missing.isEmpty(), "missing from /metrics: $missing")
        assertTrue("""api_errors_total{application="webcrawler-api",code="not_found"} 1.0""" in scrape)
        assertTrue("""api_seeds_result_total{application="webcrawler-api",result="new"} 1.0""" in scrape)
        assertTrue("""api_stats_duration_seconds_count{application="webcrawler-api"} 1""" in scrape)
        assertTrue("""search_results_empty_total{application="webcrawler-api"} 1.0""" in scrape)
        redis.close()
    }
}
