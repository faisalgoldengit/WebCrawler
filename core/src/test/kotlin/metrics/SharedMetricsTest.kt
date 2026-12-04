package org.example.metrics

import com.zaxxer.hikari.HikariDataSource
import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.example.data.db.DatabaseFactory
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class SharedMetricsTest {

    @Test
    fun `safe gauge reports the value, and NaN instead of throwing`() {
        val registry = SimpleMeterRegistry()
        var fail = false
        safeGauge(registry, "test.gauge", "test") { if (fail) error("redis down") else 7 }

        assertEquals(7.0, registry.get("test.gauge").gauge().value())
        fail = true
        assertTrue(registry.get("test.gauge").gauge().value().isNaN())
    }

    @Test
    fun `redis metrics registers every script and the pool gauges at zero`() {
        val registry = SimpleMeterRegistry()
        RedisMetrics(registry, { 3 }, { 2 }, { 1 })

        val scripts = registry.find("crawler.redis.script.duration").timers().map { it.id.getTag("script") }.toSet()
        assertEquals(setOf("enqueue", "claim", "release", "ack", "retry", "reap", "drain", "migrate"), scripts)
        assertEquals(8, registry.find("crawler.redis.script.errors").counters().size)
        assertEquals(3.0, registry.get("redis.pool.active").gauge().value())
        assertEquals(2.0, registry.get("redis.pool.idle").gauge().value())
        assertEquals(1.0, registry.get("redis.pool.waiters").gauge().value())
    }

    @Test
    fun `script timing records the duration, and an error on failure`() {
        val registry = SimpleMeterRegistry()
        val metrics = RedisMetrics(registry, { 0 }, { 0 }, { 0 })

        assertEquals(42, metrics.time(RedisMetrics.Script.CLAIM) { 42 })
        assertFailsWith<IllegalStateException> { metrics.time(RedisMetrics.Script.ACK) { error("boom") } }

        val claim = registry.get("crawler.redis.script.duration").tag("script", "claim").timer()
        val ack = registry.get("crawler.redis.script.duration").tag("script", "ack").timer()
        assertEquals(1, claim.count())
        assertEquals(1, ack.count())
        assertEquals(0.0, registry.get("crawler.redis.script.errors").tag("script", "claim").counter().count())
        assertEquals(1.0, registry.get("crawler.redis.script.errors").tag("script", "ack").counter().count())
    }

    @Test
    fun `our summaries get histogram buckets, others don't`() {
        val registry = createMeterRegistry("test", bindJvmMetrics = false)
        DistributionSummary.builder("crawler.test.bytes").baseUnit("bytes").register(registry).record(5_000.0)
        DistributionSummary.builder("crawler.test.count").register(registry).record(5.0)
        DistributionSummary.builder("other.test.count").register(registry).record(5.0)

        val scrape = registry.scrape()
        assertTrue("crawler_test_bytes_bucket" in scrape)
        assertTrue("crawler_test_count_bucket" in scrape)
        assertFalse("other_test_count_bucket" in scrape)
    }

    @Test
    fun `hikari pool registers its meters with the pool name, and acquire time as a histogram`() {
        val registry = createMeterRegistry("test", bindJvmMetrics = false)
        val config = DatabaseFactory.hikariConfig("jdbc:postgresql://localhost:1/none", "u", "p", 2, "test-db", registry)
            .apply { initializationFailTimeout = -1 }   // start without a database
        HikariDataSource(config).use {
            val scrape = registry.scrape()
            assertTrue("""hikaricp_connections_pending{application="test",pool="test-db"}""" in scrape, scrape)
            assertTrue("hikaricp_connections_acquire_seconds_bucket" in scrape)
        }
    }
}
