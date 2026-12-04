package org.example

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import org.example.crawler.metrics.CrawlerMetrics
import org.example.data.MigrationResult
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.example.data.RequeueResult
import kotlin.coroutines.cancellation.CancellationException

private val log = org.slf4j.LoggerFactory.getLogger("QueueRecovery")

// requeued / deadLettered: URLs recovered from dead instances' processing lists.
// legacyMigrated / legacyDead: entries of the pre-frontier crawler:queue moved into frontiers / malformed ones.
// deadInstances: distinct instances without a heartbeat whose processing lists this pass found.
data class ReapResult(
    val requeued: Int, val deadLettered: Int, val legacyMigrated: Int = 0, val legacyDead: Int = 0,
    val deadInstances: Int = 0,
)

// Keeps instance:<id>:alive set while this process lives. If the process dies the key expires after ttlMs
// and the reapers of the other instances move its processing lists back to their host frontiers.
// A process that stalls longer than ttlMs (GC pause, starved pool) is reaped while still alive, so its
// in-flight URLs may be crawled twice: accepted, saves are upserts.
suspend fun runHeartbeat(redisClient: RedisClient, instanceId: String, ttlMs: Long, intervalMs: Long, metrics: CrawlerMetrics) {
    while (currentCoroutineContext().isActive) {
        try {
            redisClient.heartbeat(instanceId, ttlMs)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            metrics.recordHeartbeatFailure()
            log.warn("heartbeat for $instanceId failed", e)
        }
        delay(intervalMs)
    }
}

// One pass over every processing list. Lists whose instance has no heartbeat are drained back to their host frontiers,
// one atomic Lua step per URL. Every instance runs this; two reapers on the same list never move a URL twice
// because each step pops it, so no lock is needed.
suspend fun reapOnce(redisClient: RedisClient, maxAttempts: Int): ReapResult {
    var requeued = 0
    var deadLettered = 0
    val deadInstances = mutableSetOf<String>()
    for (key in redisClient.scanProcessingKeys()) {
        val instanceId = RedisKeys.instanceIdOf(key) ?: continue
        if (redisClient.isAlive(instanceId)) continue
        deadInstances += instanceId

        while (true) {
            when (redisClient.reapOne(key, maxAttempts) ?: break) {
                RequeueResult.REQUEUED -> requeued++
                RequeueResult.DEAD_LETTERED -> {
                    deadLettered++
                    log.warn("a URL from $key was recovered more than $maxAttempts times, moved to ${RedisKeys.DEAD}")
                }
                RequeueResult.NOT_FOUND -> break
            }
        }
    }
    // Bare URLs from pre-frontier processing lists were just pushed to the legacy queue: move them on now,
    // in the same pass. Compare-and-move per URL, so concurrent reapers never move one twice.
    val migration = redisClient.migrateLegacyQueue()
    return ReapResult(requeued, deadLettered, migration.moved, migration.dead, deadInstances.size)
}

suspend fun runReaper(redisClient: RedisClient, intervalMs: Long, maxAttempts: Int, metrics: CrawlerMetrics) {
    while (currentCoroutineContext().isActive) {
        try {
            val start = System.nanoTime()
            val result = reapOnce(redisClient, maxAttempts)
            metrics.recordReaperPass(System.nanoTime() - start)
            metrics.recordReaperRequeued(result.requeued)
            metrics.recordDeadInstances(result.deadInstances)
            metrics.recordDeadLettered(result.deadLettered + result.legacyDead)
            metrics.recordLegacyMigrated(MigrationResult(result.legacyMigrated, result.legacyDead))
            if (result != ReapResult(0, 0)) log.info("reaper recovered $result")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("reaper pass failed", e)
        }
        delay(intervalMs)
    }
}
