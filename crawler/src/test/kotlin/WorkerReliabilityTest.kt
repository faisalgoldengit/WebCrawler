package org.example

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpStatusCode
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import redis.clients.jedis.JedisPooled
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

@Testcontainers
class WorkerReliabilityTest {

    companion object {
        @Container @JvmStatic
        val container = redisContainer()

        lateinit var redis: RedisClient
        lateinit var raw: JedisPooled

        @BeforeAll @JvmStatic
        fun connect() {
            redis = RedisClient(container.host, container.getMappedPort(6379))
            raw = JedisPooled(container.host, container.getMappedPort(6379))
        }

        @AfterAll @JvmStatic
        fun close() {
            redis.close()
            raw.close()
        }
    }

    private val workerId = "test-host-1:0"
    private val queue = RedisKeys.QUEUE
    private val processing = RedisKeys.processing(workerId)
    private val running = AtomicBoolean(true)
    private val registry = SimpleMeterRegistry()
    private val metrics = testMetrics(registry)

    @BeforeTest
    fun flush() {
        raw.flushAll()
        running.set(true)
    }

    private fun kotlinx.coroutines.CoroutineScope.startWorker(process: suspend (String) -> UrlOutcome) =
        launch(Dispatchers.IO) {
            runWorker(workerId, redis, running, maxPages = 1_000, maxAttempts = 3, metrics = metrics,
                pollTimeoutSec = 1, process = process)
        }

    @Test
    fun `url being processed is in the worker's processing list, not the queue`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val gate = CompletableDeferred<Unit>()
        redis.pushUrl(queue, "u")

        val worker = startWorker { entered.complete(Unit); gate.await(); UrlOutcome.DONE }
        withTimeout(10_000) { entered.await() }

        assertEquals(listOf("u"), raw.lrange(processing, 0, -1))
        assertEquals(0, raw.llen(queue))

        gate.complete(Unit)
        running.set(false)
        worker.join()
    }

    @Test
    fun `normal completion empties the processing list and clears attempts`() = runBlocking {
        raw.hset(RedisKeys.ATTEMPTS, "u", "2")
        redis.pushUrl(queue, "u")

        val worker = startWorker { running.set(false); UrlOutcome.DONE }
        worker.join()

        assertEquals(0, raw.llen(processing))
        assertEquals(0, raw.llen(queue))
        assertNull(raw.hget(RedisKeys.ATTEMPTS, "u"))
    }

    @Test
    fun `rate-limited url is back in the queue and not in the processing list`() = runBlocking {
        val url = "https://site.test/page"
        val client = HttpClient(MockEngine { respond("", HttpStatusCode.NotFound) })   // robots.txt: none
        val robots = RobotsTxtService(redis, client)
        raw.set("ratelimit:site.test", "1")                // domain is busy -> processUrl must requeue
        raw.hset(RedisKeys.ATTEMPTS, url, "1")
        redis.pushUrl(queue, url)

        val worker = startWorker { u ->
            processUrl("site.test", u, queue, processing, client, redis, robots, metrics).also { running.set(false) }
        }
        worker.join()

        assertEquals(listOf(url), raw.lrange(queue, 0, -1))
        assertEquals(0, raw.llen(processing))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, url))   // a requeue is not a success: counter kept
    }

    @Test
    fun `worker cancelled mid-fetch leaves its url in the processing list, drain requeues it`() = runBlocking {
        val url = "https://site.test/slow"
        val fetching = CompletableDeferred<Unit>()
        val client = HttpClient(MockEngine { request ->
            if (request.url.encodedPath == "/robots.txt") respond("", HttpStatusCode.NotFound)
            else { fetching.complete(Unit); awaitCancellation() }    // page fetch hangs forever
        })
        val robots = RobotsTxtService(redis, client)
        redis.pushUrl(queue, url)

        val worker = startWorker { u -> processUrl("site.test", u, queue, processing, client, redis, robots, metrics) }
        withTimeout(10_000) { fetching.await() }
        worker.cancelAndJoin()

        // Cancellation is not completion: no ack, the URL is still owned by this worker.
        assertEquals(listOf(url), raw.lrange(processing, 0, -1))
        assertEquals(0, raw.llen(queue))

        // What the shutdown hook does once every worker has stopped.
        redis.drainProcessing(queue, processing)

        assertEquals(listOf(url), raw.lrange(queue, 0, -1))
        assertEquals(0, raw.llen(processing))
        assertNull(raw.hget(RedisKeys.ATTEMPTS, url))           // shutdown is not the URL's fault
    }

    @Test
    fun `unexpected exception moves the url back to the queue and counts the attempt`() = runBlocking {
        redis.pushUrl(queue, "u")

        val worker = startWorker { running.set(false); error("boom") }
        worker.join()

        assertEquals(listOf("u"), raw.lrange(queue, 0, -1))
        assertEquals(0, raw.llen(processing))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "u"))
    }

    @Test
    fun `url failing past maxAttempts is dead-lettered and counted`() = runBlocking {
        raw.hset(RedisKeys.ATTEMPTS, "u", "3")
        redis.pushUrl(queue, "u")

        val worker = startWorker { running.set(false); error("boom") }
        worker.join()

        assertEquals(listOf("u"), raw.lrange(RedisKeys.DEAD, 0, -1))
        assertEquals(0, raw.llen(queue))
        assertEquals(1.0, registry.counter("crawler.dead_lettered").count())
    }

    @Test
    fun `cancellation right after processUrl returns still acks exactly once`() = runBlocking {
        redis.pushUrl(queue, "u")

        val worker = startWorker {
            currentCoroutineContext().job.cancel()        // cancellation arrives as processing completes
            UrlOutcome.DONE
        }
        worker.join()

        assertTrue(worker.isCancelled)
        assertEquals(0, raw.llen(processing))
        assertEquals(0, raw.llen(queue))                  // not re-pushed by any recovery path
        assertNull(raw.hget(RedisKeys.ATTEMPTS, "u"))
    }

    @Test
    fun `leftover url in the processing list is requeued on worker startup`() = runBlocking {
        raw.lpush(processing, "old")
        redis.pushUrl(queue, "new")
        val seen = CopyOnWriteArrayList<String>()
        val inflight = CopyOnWriteArrayList<Long>()

        val worker = startWorker { u ->
            seen += u
            inflight += raw.llen(processing)
            if (seen.size == 2) running.set(false)
            UrlOutcome.DONE
        }
        worker.join()

        assertEquals(setOf("old", "new"), seen.toSet())
        assertEquals(listOf(1L, 1L), inflight)            // never more than one URL per worker
        assertEquals(0, raw.llen(processing))
        assertEquals(0, raw.llen(queue))
    }
}
