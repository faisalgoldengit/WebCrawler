package org.example.data

// Result of CLAIM: a URL whose host this worker now holds, how long until some host is ready,
// nothing to crawl at all, or the page cap reached.
sealed interface Claim {
    // lateMs: how long the host had been ready before this claim (waiting for a free worker). Not part of equality.
    data class Url(val host: String, val url: String) : Claim {
        var lateMs: Long = 0L
            private set

        constructor(host: String, url: String, lateMs: Long) : this(host, url) { this.lateMs = lateMs }
    }
    data class Wait(val ms: Long) : Claim
    data object Empty : Claim
    data object Cap : Claim
}

enum class EnqueueStatus { NEW, DUPLICATE, OUT_OF_SCOPE }

// One status per URL passed to ENQUEUE, in the same order.
data class EnqueueResult(val statuses: List<EnqueueStatus>) {
    val new get() = statuses.count { it == EnqueueStatus.NEW }
    val duplicate get() = statuses.count { it == EnqueueStatus.DUPLICATE }
    val outOfScope get() = statuses.count { it == EnqueueStatus.OUT_OF_SCOPE }
}

// Legacy crawler:queue entries moved into frontiers, and malformed ones sent to crawler:dead.
data class MigrationResult(val moved: Int, val dead: Int)

// What happened to a URL that was moved out of a processing list after a failure or crash.
enum class RequeueResult { REQUEUED, DEAD_LETTERED, NOT_FOUND }

// Crawl progress counters for GET /api/v1/stats, read in one round trip.
data class FrontierSnapshot(
    val frontierSize: Long,     // crawler:frontier:size
    val visitedUrls: Long,      // SCARD visited:urls
    val hostsTracked: Long,     // ZCARD crawler:domains:ready
    val hostsHeld: Long,        // HLEN crawler:domains:holder
    val claimed: Long,          // crawler:claimed
    val deadLettered: Long,     // LLEN crawler:dead
)

// Hosts with the most queued URLs. truncated = too many hosts tracked to look at each one, so hosts is empty.
data class TopHosts(val hosts: List<HostQueue>, val truncated: Boolean)
data class HostQueue(val host: String, val queued: Long)

// robots.txt policy as cached in Redis (null policy = the last fetch failed), with the cache entry's remaining TTL.
data class CachedRobots(val policy: RobotPolicy?, val ttlMs: Long)
