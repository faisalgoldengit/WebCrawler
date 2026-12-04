package org.example.data

import org.example.metrics.RedisMetrics
import java.security.MessageDigest

// A Lua script with its SHA1, the id EVALSHA uses (the same value SCRIPT LOAD returns), and the name its
// metrics are tagged with.
class LuaScript(val name: RedisMetrics.Script, val source: String) {
    val sha: String = MessageDigest.getInstance("SHA-1").digest(source.toByteArray()).joinToString("") { "%02x".format(it) }
}

// Lua scripts for the per-host frontier. Redis runs each script atomically: no other command runs between
// its first and last call, so every check-then-act inside one script is race-free across all crawler instances.
// Every timestamp comes from redis.call('TIME') (one clock for every instance), never from the JVM.
//
// Cluster note: the scripts touch keys they compute themselves (crawler:frontier:<host>) and keys not passed in
// KEYS. That is fine on a single Redis (or a primary + replicas) but NOT on Redis Cluster.
internal object FrontierScripts {

    private val PRELUDE = """
        local FRONTIER, READY, HOLDER = '${RedisKeys.FRONTIER_PREFIX}', '${RedisKeys.DOMAINS_READY}', '${RedisKeys.DOMAINS_HOLDER}'
        local ALLOWED, SIZE, CLAIMED = '${RedisKeys.ALLOWED_HOSTS}', '${RedisKeys.FRONTIER_SIZE}', '${RedisKeys.CLAIMED}'
        local VISITED, ATTEMPTS, DEAD, LEGACY = '${RedisKeys.VISITED}', '${RedisKeys.ATTEMPTS}', '${RedisKeys.DEAD}', '${RedisKeys.LEGACY_QUEUE}'

        local function now_ms()
          local t = redis.call('TIME')
          return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
        end

        -- Push without the visited check (requeue paths and migration). ZADD NX: a held or cooling-down host
        -- keeps its future score; a host that is not tracked becomes ready now.
        local function force_enqueue(host, url, now)
          redis.call('LPUSH', FRONTIER .. host, url)
          redis.call('INCR', SIZE)
          redis.call('ZADD', READY, 'NX', now, host)
        end

        -- "host\turl" -> host, url. A payload without a tab is a bare URL from the pre-frontier version.
        local function split(p)
          local i = string.find(p, '\t', 1, true)
          if i then return string.sub(p, 1, i - 1), string.sub(p, i + 1) end
          return nil, p
        end

        -- Counts the attempt (keyed by url), dead-letters past max, otherwise back to the host frontier
        -- (or to the legacy queue for a bare URL, which the migration then moves). 1 = requeued, 2 = dead.
        local function requeue_or_dead(payload, max)
          local host, url = split(payload)
          if redis.call('HINCRBY', ATTEMPTS, url, 1) > max then
            redis.call('LPUSH', DEAD, url)
            return 2
          end
          if host then force_enqueue(host, url, now_ms()) else redis.call('LPUSH', LEGACY, url) end
          return 1
        end
    """.trimIndent()

    private fun script(name: RedisMetrics.Script, body: String) = LuaScript(name, PRELUDE + "\n" + body.trimIndent())

    // ARGV = host1, url1, host2, url2, ... -> one status per pair: 1 new, 0 duplicate, -1 out of scope.
    // Scope is checked before SADD so an out-of-scope URL is not marked visited (it could come into scope later).
    val ENQUEUE = script(RedisMetrics.Script.ENQUEUE, """
        local now, res = now_ms(), {}
        for i = 1, #ARGV, 2 do
          local host, url = ARGV[i], ARGV[i + 1]
          if redis.call('SISMEMBER', ALLOWED, host) == 0 then res[#res + 1] = -1
          elseif redis.call('SADD', VISITED, url) == 0 then res[#res + 1] = 0
          else force_enqueue(host, url, now) res[#res + 1] = 1 end
        end
        return res
    """)

    // KEYS[1] = processing list; ARGV = workerId, holdMs, maxPages.
    // Takes the ready host with the lowest score (fair round-robin), moves its oldest URL into the processing
    // list and holds the host for holdMs (the score doubles as the hold expiry, so a crashed holder's host
    // becomes claimable again on its own). Returns {'URL', host, url, lateMs} | {'WAIT', ms} | {'EMPTY'} | {'CAP'},
    // where lateMs = now - score: how long the host had been ready before a worker took it.
    val CLAIM = script(RedisMetrics.Script.CLAIM, """
        if tonumber(redis.call('GET', CLAIMED) or '0') >= tonumber(ARGV[3]) then return {'CAP'} end
        local now = now_ms()
        for _ = 1, 10 do
          local c = redis.call('ZRANGEBYSCORE', READY, '-inf', now, 'WITHSCORES', 'LIMIT', 0, 1)
          if #c == 0 then break end
          local host = c[1]
          local url = redis.call('RPOP', FRONTIER .. host)
          if url then
            redis.call('LPUSH', KEYS[1], host .. '\t' .. url)
            redis.call('DECR', SIZE)
            redis.call('INCR', CLAIMED)
            redis.call('ZADD', READY, 'XX', now + tonumber(ARGV[2]), host)
            redis.call('HSET', HOLDER, host, ARGV[1])
            return {'URL', host, url, tostring(math.max(0, now - tonumber(c[2])))}
          end
          -- Ready and empty: the only place a host stops being tracked. Held or cooling hosts are never removed.
          redis.call('ZREM', READY, host)
          redis.call('HDEL', HOLDER, host)
        end
        local first = redis.call('ZRANGE', READY, 0, 0, 'WITHSCORES')
        if #first == 0 then return {'EMPTY'} end
        return {'WAIT', tostring(math.max(0, tonumber(first[2]) - now))}
    """)

    // ARGV = host, workerId, delayMs. Fencing: only the current holder may release, so a worker whose hold
    // expired (and whose host someone else now holds) cannot shorten the new holder's slot. The host stays in
    // READY even with an empty frontier so URLs arriving during the cooldown still respect it.
    val RELEASE = script(RedisMetrics.Script.RELEASE, """
        if redis.call('HGET', HOLDER, ARGV[1]) ~= ARGV[2] then return 0 end
        redis.call('HDEL', HOLDER, ARGV[1])
        redis.call('ZADD', READY, 'XX', now_ms() + tonumber(ARGV[3]), ARGV[1])
        return 1
    """)

    // KEYS[1] = processing list; ARGV = payload, maxAttempts. Live worker, unexpected exception.
    // LREM first: if the payload is already gone, nothing is pushed (0 = not found), so no duplicate.
    val RETRY = script(RedisMetrics.Script.RETRY, """
        if redis.call('LREM', KEYS[1], 1, ARGV[1]) == 0 then return 0 end
        return requeue_or_dead(ARGV[1], tonumber(ARGV[2]))
    """)

    // KEYS[1] = processing list of a dead instance; ARGV = maxAttempts. One element per call (0 = list empty):
    // two reapers on the same list each pop different elements, so nothing moves twice and no lock is needed.
    val REAP = script(RedisMetrics.Script.REAP, """
        local p = redis.call('RPOP', KEYS[1])
        if not p then return 0 end
        return requeue_or_dead(p, tonumber(ARGV[1]))
    """)

    // KEYS[1] = processing list. Graceful shutdown: everything goes back, no attempt counted.
    val DRAIN = script(RedisMetrics.Script.DRAIN, """
        local n, now = 0, now_ms()
        while true do
          local p = redis.call('RPOP', KEYS[1])
          if not p then return n end
          local host, url = split(p)
          if host then force_enqueue(host, url, now) else redis.call('LPUSH', LEGACY, url) end
          n = n + 1
        end
    """)

    // ARGV = expectedTail, host, url (host '' = malformed). Compare-and-move for the legacy migration: Lua cannot
    // normalise URLs, so Kotlin normalises the tail it read and this pops it only if it is still the tail.
    // 0 = the tail changed (another migrator got there first), 1 = moved, 2 = dead-lettered.
    val MIGRATE_ONE = script(RedisMetrics.Script.MIGRATE, """
        if redis.call('LINDEX', LEGACY, -1) ~= ARGV[1] then return 0 end
        redis.call('RPOP', LEGACY)
        if ARGV[2] == '' then
          redis.call('LPUSH', DEAD, ARGV[1])
          return 2
        end
        redis.call('SADD', ALLOWED, ARGV[2])
        force_enqueue(ARGV[2], ARGV[3], now_ms())
        return 1
    """)
}
