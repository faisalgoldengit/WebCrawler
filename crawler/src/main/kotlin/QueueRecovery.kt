package org.example

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import org.example.crawler.metrics.CrawlerMetrics
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.example.data.RequeueResult
import kotlin.coroutines.cancellation.CancellationException

private val log = org.slf4j.LoggerFactory.getLogger("QueueRecovery")

data class ReapResult(val requeued: Int, val deadLettered: Int)

// Keeps instance:<id>:alive set while this process lives. If the process dies the key expires after ttlMs
// and the reapers of the other instances move its processing lists back to the queue.
// A process that stalls longer than ttlMs (GC pause, starved pool) is reaped while still alive, so its
// in-flight URLs may be crawled twice: accepted, saves are upserts.
suspend fun runHeartbeat(redisClient: RedisClient, instanceId: String, ttlMs: Long, intervalMs: Long) {
    while (currentCoroutineContext().isActive) {
        try {
            redisClient.heartbeat(instanceId, ttlMs)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("heartbeat for $instanceId failed", e)
        }
        delay(intervalMs)
    }
}

// One pass over every processing list. Lists whose instance has no heartbeat are drained back to the queue,
// one atomic Lua step per URL. Every instance runs this; two reapers on the same list never move a URL twice
// because each step pops it, so no lock is needed.
suspend fun reapOnce(redisClient: RedisClient, maxAttempts: Int): ReapResult {
    var requeued = 0
    var deadLettered = 0
    for (key in redisClient.scanProcessingKeys()) {
        val instanceId = RedisKeys.instanceIdOf(key) ?: continue
        if (redisClient.isAlive(instanceId)) continue

        while (true) {
            when (redisClient.reapOne(RedisKeys.QUEUE, key, maxAttempts) ?: break) {
                RequeueResult.REQUEUED -> requeued++
                RequeueResult.DEAD_LETTERED -> {
                    deadLettered++
                    log.warn("a URL from $key was recovered more than $maxAttempts times, moved to ${RedisKeys.DEAD}")
                }
                RequeueResult.NOT_FOUND -> break
            }
        }
    }
    return ReapResult(requeued, deadLettered)
}

suspend fun runReaper(redisClient: RedisClient, intervalMs: Long, maxAttempts: Int, metrics: CrawlerMetrics) {
    while (currentCoroutineContext().isActive) {
        try {
            val result = reapOnce(redisClient, maxAttempts)
            metrics.recordReaperRequeued(result.requeued)
            metrics.recordDeadLettered(result.deadLettered)
            if (result.requeued + result.deadLettered > 0) log.info("reaper recovered $result")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("reaper pass failed", e)
        }
        delay(intervalMs)
    }
}
