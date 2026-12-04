package org.example.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import java.util.concurrent.TimeUnit

// Rules for every meter in this project:
//   - Tags only from a small fixed set of values. Never a URL, host, path, query text, instance id or
//     exception message. Exception tags are the simple class name, `other` outside a known list.
//   - Names are lowercase and dot-separated, in base units (exported as _seconds, _bytes, _total).
//   - Every meter has a description and is registered in its class's constructor, so /metrics lists it at zero.
//   - Gauges that call Redis or Postgres are O(1), one round trip, and never throw (see safeGauge).

// The Redis side of a process: connection pool usage and the Lua scripts of the frontier.
class RedisMetrics(registry: MeterRegistry, poolActive: () -> Int, poolIdle: () -> Int, poolWaiters: () -> Int) {

    // Every frontier operation. "ack" is a MULTI/EXEC, not a Lua script, but it is timed the same way.
    enum class Script(val tag: String) {
        ENQUEUE("enqueue"), CLAIM("claim"), RELEASE("release"), ACK("ack"),
        RETRY("retry"), REAP("reap"), DRAIN("drain"), MIGRATE("migrate"),
    }

    private val durations = Script.entries.associateWith { script ->
        Timer.builder("crawler.redis.script.duration")
            .description("Round trip of one frontier script, including the EVAL fallback after NOSCRIPT")
            .tag("script", script.tag)
            .register(registry)
    }

    private val errors = Script.entries.associateWith { script ->
        Counter.builder("crawler.redis.script.errors")
            .description("Frontier scripts that failed (connection error, script error)")
            .tag("script", script.tag)
            .register(registry)
    }

    init {
        // In-memory pool counters: cheap, and they cannot fail.
        Gauge.builder("redis.pool.active") { poolActive().toDouble() }
            .description("Jedis connections currently borrowed")
            .register(registry)
        Gauge.builder("redis.pool.idle") { poolIdle().toDouble() }
            .description("Jedis connections idle in the pool")
            .register(registry)
        Gauge.builder("redis.pool.waiters") { poolWaiters().toDouble() }
            .description("Threads waiting for a Jedis connection")
            .register(registry)
    }

    fun <T> time(script: Script, block: () -> T): T {
        val start = System.nanoTime()
        try {
            return block()
        } catch (e: Exception) {
            errors.getValue(script).increment()
            throw e
        } finally {
            durations.getValue(script).record(System.nanoTime() - start, TimeUnit.NANOSECONDS)
        }
    }
}
