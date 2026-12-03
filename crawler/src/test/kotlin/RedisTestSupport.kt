package org.example

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import org.example.crawler.metrics.CrawlerMetrics
import org.testcontainers.containers.GenericContainer

fun redisContainer() = GenericContainer<Nothing>("redis:7-alpine").apply { withExposedPorts(6379) }

fun testMetrics(registry: SimpleMeterRegistry = SimpleMeterRegistry()) = CrawlerMetrics(registry, queueSize = { 0L })

// Polls until the condition holds; fails the test after the timeout.
suspend fun eventually(timeoutMs: Long = 10_000, condition: () -> Boolean) = withTimeout(timeoutMs) {
    while (!condition()) delay(50)
}
