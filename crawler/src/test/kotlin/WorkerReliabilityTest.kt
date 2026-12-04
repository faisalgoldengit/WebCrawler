package org.example

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.example.data.Claim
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

// Worker loop: claim -> process -> ack, and what happens to the URL on cancellation, failure and restart.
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
    private val processing = RedisKeys.processing(workerId)
    private val running = AtomicBoolean(true)
    private val registry = SimpleMeterRegistry()
    private val metrics = testMetrics(registry)

    // holdMs = 0: the fake `process` lambdas never RELEASE, so let the host be claimable again at once.
    private val settings = WorkerSettings(maxPages = 1_000, maxAttempts = 3, holdMs = 0, claimMaxWaitMs = 50, idleExitMs = 300)

    @BeforeTest
    fun flush() {
        raw.flushAll()
        running.set(true)
    }

    private fun CoroutineScope.startWorker(
        settings: WorkerSettings = this@WorkerReliabilityTest.settings,
        process: suspend (Claim.Url) -> Unit,
    ) = launch(Dispatchers.IO) { runWorker(workerId, redis, running, settings, metrics, process) }

    @Test
    fun `url being processed is in the worker's processing list, not the frontier`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val gate = CompletableDeferred<Unit>()
        redis.seed(listOf(n("https://a.test/1")))

        val worker = startWorker { entered.complete(Unit); gate.await() }
        withTimeout(10_000) { entered.await() }

        assertEquals(listOf(RedisKeys.payload("a.test", "https://a.test/1")), raw.lrange(processing, 0, -1))
        assertEquals(0, raw.llen(RedisKeys.frontier("a.test")))

        gate.complete(Unit)
        running.set(false)
        worker.join()
    }

    @Test
    fun `normal completion empties the processing list and clears attempts`() = runBlocking {
        raw.hset(RedisKeys.ATTEMPTS, "https://a.test/1", "2")
        redis.seed(listOf(n("https://a.test/1")))

        startWorker { running.set(false) }.join()

        assertEquals(0, raw.llen(processing))
        assertEquals(0, raw.llen(RedisKeys.frontier("a.test")))
        assertNull(raw.hget(RedisKeys.ATTEMPTS, "https://a.test/1"))
    }

    @Test
    fun `worker cancelled mid-fetch keeps its url, releases the host, and drain requeues the url`() = runBlocking {
        val fetching = CompletableDeferred<Unit>()
        val ctx = testContext(redis, fetcher = { fetching.complete(Unit); awaitCancellation() }, metrics = metrics)
        redis.seed(listOf(n("https://a.test/slow")))

        val worker = startWorker(settings.copy(holdMs = 60_000)) { claim -> processUrl(claim, workerId, ctx) }
        withTimeout(10_000) { fetching.await() }
        worker.cancelAndJoin()

        // Cancellation is not completion: no ack, the URL is still owned by this worker...
        assertEquals(listOf(RedisKeys.payload("a.test", "https://a.test/slow")), raw.lrange(processing, 0, -1))
        // ...but the host slot was released (finally + NonCancellable).
        assertNull(raw.hget(RedisKeys.DOMAINS_HOLDER, "a.test"))

        redis.drainProcessing(processing)                      // what the shutdown hook does

        assertEquals(listOf("https://a.test/slow"), raw.lrange(RedisKeys.frontier("a.test"), 0, -1))
        assertEquals(0, raw.llen(processing))
        assertNull(raw.hget(RedisKeys.ATTEMPTS, "https://a.test/slow"))   // shutdown is not the URL's fault
    }

    @Test
    fun `unexpected exception puts the url back in its frontier and counts the attempt`() = runBlocking {
        redis.seed(listOf(n("https://a.test/1")))

        startWorker { running.set(false); error("boom") }.join()

        assertEquals(listOf("https://a.test/1"), raw.lrange(RedisKeys.frontier("a.test"), 0, -1))
        assertEquals(0, raw.llen(processing))
        assertEquals("1", raw.hget(RedisKeys.ATTEMPTS, "https://a.test/1"))
    }

    @Test
    fun `url failing past maxAttempts is dead-lettered and counted`() = runBlocking {
        raw.hset(RedisKeys.ATTEMPTS, "https://a.test/1", "3")
        redis.seed(listOf(n("https://a.test/1")))

        startWorker { running.set(false); error("boom") }.join()

        assertEquals(listOf("https://a.test/1"), raw.lrange(RedisKeys.DEAD, 0, -1))
        assertEquals(0, raw.llen(RedisKeys.frontier("a.test")))
        assertEquals(1.0, registry.counter("crawler.dead_lettered").count())
    }

    @Test
    fun `cancellation right after process returns still acks exactly once`() = runBlocking {
        redis.seed(listOf(n("https://a.test/1")))

        val worker = startWorker { currentCoroutineContext().job.cancel() }
        worker.join()

        assertTrue(worker.isCancelled)
        assertEquals(0, raw.llen(processing))
        assertEquals(0, raw.llen(RedisKeys.frontier("a.test")))       // not re-pushed by any recovery path
        assertNull(raw.hget(RedisKeys.ATTEMPTS, "https://a.test/1"))
    }

    @Test
    fun `leftovers from a crashed process are recovered with attempt counting on startup`() = runBlocking {
        raw.sadd(RedisKeys.ALLOWED_HOSTS, "old.test")
        raw.lpush(processing, RedisKeys.payload("old.test", "https://old.test/1"))
        val attemptsSeen = CopyOnWriteArrayList<String?>()
        val inflight = CopyOnWriteArrayList<Long>()

        startWorker { claim ->
            attemptsSeen += raw.hget(RedisKeys.ATTEMPTS, claim.url)
            inflight += raw.llen(processing)
            running.set(false)
        }.join()

        assertEquals(listOf<String?>("1"), attemptsSeen)          // recovered with REAP semantics, not DRAIN
        assertEquals(listOf(1L), inflight)                         // never more than one URL per worker
        assertEquals(0, raw.llen(processing))
    }

    @Test
    fun `worker stops at the page cap`() = runBlocking {
        redis.seed(listOf(n("https://a.test/1"), n("https://b.test/1"), n("https://c.test/1")))
        val seen = CopyOnWriteArrayList<String>()

        withTimeout(10_000) { startWorker(settings.copy(maxPages = 2)) { seen += it.url }.join() }

        assertEquals(2, seen.size)
        assertEquals(1.0, registry.counter("crawler.claim.result", "result", "cap").count())
    }

    @Test
    fun `worker exits after idleExitMs of continuous empty claims`() = runBlocking {
        withTimeout(5_000) { startWorker { }.join() }
        assertTrue(registry.counter("crawler.claim.result", "result", "empty").count() >= 1.0)
    }
}
