package org.example.crawler.metrics

import org.example.crawlerMetrics
import org.example.data.RedisClient
import org.example.metrics.createMeterRegistry
import kotlin.test.Test
import kotlin.test.assertTrue

// The crawler's registry wired as in main, with Redis unreachable: /metrics still lists every meter,
// and the Redis gauges read NaN instead of failing the scrape.
class CrawlerScrapeTest {

    @Test
    fun `scrape lists every crawler, redis and jvm meter`() {
        val registry = createMeterRegistry("webcrawler-crawler")
        val redis = RedisClient("localhost", 1, registry = registry)   // nothing listens on port 1
        crawlerMetrics(registry, redis, workers = 4, processingKeys = listOf("crawler:processing:test:0"))

        val scrape = registry.scrape()
        val expected = listOf(
            "crawler_fetch_duration_seconds_bucket", "crawler_pages_crawled_total", "crawler_page_bytes_bucket",
            "crawler_parse_duration_seconds_bucket", "crawler_url_duration_seconds_bucket",
            "crawler_index_duration_seconds_bucket", "crawler_index_errors_total", "crawler_robots_lookup_total",
            "crawler_robots_decision_total", "crawler_cooldown_capped_total", "crawler_release_fenced_total",
            "crawler_reaper_requeued_total", "crawler_reaper_pass_duration_seconds_bucket",
            "crawler_reaper_dead_instances_total", "crawler_dead_lettered_total", "crawler_retry_result_total",
            "crawler_leftovers_recovered_total", "crawler_drain_returned_total", "crawler_heartbeat_failures_total",
            "crawler_legacy_migrated_total", "crawler_claim_result_total", "crawler_claim_duration_seconds_bucket",
            "crawler_claim_lateness_seconds_bucket", "crawler_domain_slot_duration_seconds_bucket",
            "crawler_enqueue_result_total", "crawler_worker_errors_total", "crawler_workers_busy",
            "crawler_workers_configured", "crawler_instance_info", "crawler_frontier_size", "crawler_domains_tracked",
            "crawler_domains_held", "crawler_inflight", "crawler_dead_size", "crawler_claimed",
            "crawler_redis_script_duration_seconds_bucket", "crawler_redis_script_errors_total",
            "redis_pool_active", "redis_pool_idle", "redis_pool_waiters",
            "jvm_memory_used_bytes", "jvm_threads_live_threads", "process_cpu_usage", "process_uptime_seconds",
        )
        val missing = expected.filter { "\n$it{" !in scrape }
        assertTrue(missing.isEmpty(), "missing from /metrics: $missing")
        assertTrue("""crawler_frontier_size{application="webcrawler-crawler"} NaN""" in scrape)
        redis.close()
    }
}
