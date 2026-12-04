package org.example

import io.ktor.client.*
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.engine.cio.*
import io.ktor.client.network.sockets.ConnectTimeoutException
import io.ktor.client.plugins.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import io.ktor.network.sockets.SocketTimeoutException
import kotlinx.coroutines.*
import org.example.crawler.metrics.CrawlerMetrics
import org.example.crawler.metrics.FetchOutcome
import org.example.crawler.metrics.RobotsDecision
import org.example.crawler.metrics.UrlResult
import io.micrometer.core.instrument.MeterRegistry
import org.example.data.Claim
import org.example.data.MigrationResult
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.example.data.RequeueResult
import org.example.data.db.DatabaseFactory
import org.example.data.normalizeUrl
import org.example.data.repository.PageRepository
import org.example.metrics.createMeterRegistry
import org.example.metrics.startMetricsServer
import org.jsoup.Jsoup
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.cancellation.CancellationException
import kotlin.random.Random
import kotlin.time.Duration.Companion.milliseconds


private val log = org.slf4j.LoggerFactory.getLogger("Crawler")   // you already have slf4j-simple

// How a URL moves (all state in Redis, shared by every instance):
//   ENQUEUE (seed/link) -> crawler:frontier:<host>, host in crawler:domains:ready
//   CLAIM   -> URL into this worker's processing list, host held until its hold expires or RELEASE
//   RELEASE -> right after the network part; host claimable again after its crawl delay
//   ACK     -> URL leaves the processing list once the page is fully handled
//
// Accepted trade-offs:
//   - At-least-once: a URL can be crawled twice after a crash or a missed heartbeat; saves are upserts on url.
//   - The client follows redirects, so a redirect to another host is fetched inside the original host's slot,
//     outside the target host's politeness.
//   - Politeness is per host name, not per IP or registered domain (www.x.com and x.com are separate hosts).
//   - robots.txt and the first page of a host are fetched back to back in the same slot.
//   - The visited set and the frontier lists grow without bound for now.

fun main() = runBlocking {
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Kolkata"))
    val config = Config.fromEnv()
    // First, so the DB and Redis pools register their meters in it.
    val meterRegistry = createMeterRegistry("webcrawler-crawler")
    DatabaseFactory.init(config.dbUrl, config.dbUser, config.dbPassword, poolName = "crawler-db", registry = meterRegistry)
    val client = crawlerHttpClient(CIO.create(), config.userAgent, config.requestTimeoutMs)
    // Leave connection headroom above the worker count for acks, the heartbeat and the reaper.
    val redisClient = RedisClient(config.redisHost, config.redisPort, maxTotal = config.workers + 8, registry = meterRegistry)
    val processingKeys = (0 until config.workers).map { RedisKeys.processing(workerId(config.instanceId, it)) }
    val metrics = crawlerMetrics(meterRegistry, redisClient, config.workers, processingKeys)
    val robotService = RobotsTxtService(redisClient, client, config.botName, metrics)

    val port = System.getenv("METRICS_PORT")?.toInt() ?: 8081
    val metricsServer = startMetricsServer(meterRegistry, port)


    // First heartbeat before any worker takes a URL, so no reaper can mistake this instance for a dead one.
    redisClient.heartbeat(config.instanceId, config.heartbeatTtlMs)

    // URLs left in the pre-frontier shared queue go to their host frontiers (their hosts join the scope).
    val migrated = redisClient.migrateLegacyQueue()
    metrics.recordLegacyMigrated(migrated)
    if (migrated != MigrationResult(0, 0)) {
        log.info("Moved ${migrated.moved} URLs from ${RedisKeys.LEGACY_QUEUE} into host frontiers (${migrated.dead} malformed, dead-lettered)")
        metrics.recordDeadLettered(migrated.dead)
    }
    val seeded = redisClient.seed(config.seedUrls)
    log.info("Seeds ${config.seedUrls.map { it.url }}: ${seeded.new} new, ${seeded.duplicate} already seen")

    val heartbeatJob = launch(Dispatchers.IO) {
        runHeartbeat(redisClient, config.instanceId, config.heartbeatTtlMs, config.heartbeatIntervalMs, metrics)
    }
    val reaperJob = launch(Dispatchers.IO) {
        runReaper(redisClient, config.reaperIntervalMs, config.maxAttempts, metrics)
    }
    log.info("Crawler instance ${config.instanceId} started (version ${crawlerVersion()})")

    val ctx = CrawlContext(
        redisClient, robotService, HttpPageFetcher(client, metrics),
        savePage = { url, title, content -> PageRepository.save(url, title, content) },
        metrics, config.minCrawlDelayMs, config.maxCrawlDelayMs,
    )
    val settings = WorkerSettings(config.maxPages, config.maxAttempts, config.domainHoldMs, config.claimMaxWaitMs, config.idleExitMs)
    val running = java.util.concurrent.atomic.AtomicBoolean(true)
    val crawlJob = launch { LocalCrawler(config, redisClient, running, settings, ctx, metrics) }

    Runtime.getRuntime().addShutdownHook(Thread {
        log.info("Shutdown requested, finishing in-flight pages...")
        running.set(false)
        runBlocking {
            val finished = withTimeoutOrNull(10_000) { crawlJob.join() }
            if (finished == null) crawlJob.cancelAndJoin()
            heartbeatJob.cancelAndJoin()
            reaperJob.cancelAndJoin()

            // Every worker has stopped, so nothing can claim or ack a URL any more. Give back what cancelled
            // workers still held now instead of waiting for another instance's reaper, without counting an
            // attempt (shutdown is not the URL's fault). Their hosts were already released in processUrl's finally.
            // Heartbeat goes last so no reaper races the drain. If this hook is killed midway, the heartbeat
            // expires and the reapers recover the rest.
            try {
                val returned = processingKeys.sumOf { redisClient.drainProcessing(it) }
                metrics.recordDrainReturned(returned)   // rarely scraped: the process exits right after
                if (returned > 0) log.info("Returned $returned in-flight URLs to their frontiers")
                redisClient.clearHeartbeat(config.instanceId)
            } catch (e: Exception) {
                log.warn("Could not return in-flight URLs; the reaper will recover them", e)
            }
        }

        metricsServer.stop(0)
        meterRegistry.close()
        client.close()
        redisClient.close()
        DatabaseFactory.close()
        log.info("Shutdown complete")
    })

    crawlJob.join()
    // Crawl finished on its own: stop the background loops so runBlocking can return.
    heartbeatJob.cancelAndJoin()
    reaperJob.cancelAndJoin()
}

// Every crawler meter, wired to Redis the way main uses them (also used by the /metrics boot test).
fun crawlerMetrics(registry: MeterRegistry, redis: RedisClient, workers: Int, processingKeys: List<String>) =
    CrawlerMetrics(
        registry,
        workersConfigured = workers,
        version = crawlerVersion(),
        frontierSize = { redis.frontierSize() },
        domainsTracked = { redis.domainsTracked() },
        domainsHeld = { redis.domainsHeld() },
        inflight = { redis.processingLength(processingKeys) },
        deadSize = { redis.deadSize() },
        claimed = { redis.claimedCount() },
    )

// Project version, written into crawler-version.properties at build time; "dev" if the resource is missing.
fun crawlerVersion(): String =
    CrawlerMetrics::class.java.getResourceAsStream("/crawler-version.properties")
        ?.use { java.util.Properties().apply { load(it) }.getProperty("version") }
        ?: "dev"

data class Parsed_pages(val title: String, val urlFinal: String, val content: String, val links: List<String>)

suspend fun LocalCrawler(
    config: Config,
    redisClient: RedisClient,
    running: AtomicBoolean,
    settings: WorkerSettings,
    ctx: CrawlContext,
    metrics: CrawlerMetrics
) = supervisorScope {
    val handler = CoroutineExceptionHandler { _, e -> log.error("worker died", e) }

    repeat(config.workers) { n ->
        val workerId = workerId(config.instanceId, n)

        this.launch(Dispatchers.IO + handler) {
            runWorker(workerId, redisClient, running, settings, metrics) { claim -> processUrl(claim, workerId, ctx) }
        }
    }
}

// The processing list of worker n is RedisKeys.processing(workerId(instanceId, n)).
fun workerId(instanceId: String, n: Int) = "$instanceId:$n"

data class WorkerSettings(
    val maxPages: Int,
    val maxAttempts: Int,
    val holdMs: Long,           // how long a claim holds its host if the worker never releases it (crash)
    val claimMaxWaitMs: Long,   // longest sleep between two claims
    val idleExitMs: Long,       // stop after this long of continuous EMPTY claims
)

// One worker owns one processing list and handles one URL at a time, so that list holds at most one URL.
// CLAIM only hands out URLs of hosts that are ready, so a worker never takes work it may not do: when every
// host is held or cooling down it sleeps until the earliest one is ready instead of spinning.
//
// At-least-once delivery: a URL leaves the processing list only when `process` has returned. A URL can
// therefore be crawled twice (process killed after saving but before the ack, cancellation landing between
// `process` returning and the ack, or a slow instance missing its heartbeat and being reaped). That is
// accepted because PageRepository.save is an upsert on the unique url column.
suspend fun runWorker(
    workerId: String,
    redisClient: RedisClient,
    running: AtomicBoolean,
    settings: WorkerSettings,
    metrics: CrawlerMetrics,
    process: suspend (claim: Claim.Url) -> Unit,
) {
    val processingKey = RedisKeys.processing(workerId)

    // Leftovers mean the previous process with this id crashed (a graceful shutdown drains), so recover them
    // like the reaper would, counting the attempt: a URL that keeps crashing its process ends up dead-lettered.
    recoverLeftovers(redisClient, processingKey, settings.maxAttempts, metrics)

    var emptySince: Long? = null
    while (running.get()) {
        var claimed: Claim.Url? = null
        try {
            val start = System.nanoTime()
            val claim = redisClient.claim(workerId, processingKey, settings.holdMs, settings.maxPages)
            metrics.recordClaim(claim, System.nanoTime() - start)

            when (claim) {
                Claim.Cap -> {
                    log.info("worker $workerId: page cap of ${settings.maxPages} reached")
                    break
                }
                Claim.Empty -> {
                    // Nothing anywhere. Other workers may still be discovering links, so only give up after a while.
                    val since = emptySince ?: System.currentTimeMillis().also { emptySince = it }
                    if (System.currentTimeMillis() - since >= settings.idleExitMs) break
                    delay(settings.claimMaxWaitMs + jitterMs())
                }
                is Claim.Wait -> {
                    // Hosts are only held or cooling down: not idle. Sleep until the earliest one is ready.
                    emptySince = null
                    delay(claim.ms.coerceIn(20, settings.claimMaxWaitMs) + jitterMs())
                }
                is Claim.Url -> {
                    emptySince = null
                    claimed = claim
                    metrics.workerBusy()
                    try {
                        process(claim)
                        // Only reached when processing really finished. NonCancellable so a URL that did finish is
                        // still acked if cancellation arrives right now.
                        withContext(NonCancellable) { redisClient.ackUrl(processingKey, claim.host, claim.url) }
                    } finally {
                        metrics.workerIdle()
                    }
                }
            }
        } catch (e: CancellationException) {
            // Cancellation is not completion: the URL stays in the processing list and the shutdown
            // drain (or, if the process dies first, another instance's reaper) puts it back in its frontier.
            throw e
        } catch (e: Exception) {
            metrics.recordWorkerError(e)
            log.warn("worker $workerId failed on a URL", e)
            // This instance is alive, so the reaper would never reclaim the URL: give it back now.
            claimed?.let { recoverFailedUrl(redisClient, processingKey, it, settings.maxAttempts, metrics) }
            delay(1000L.milliseconds)
        }
    }
}

// Spreads the workers' wake-ups so they don't all hit CLAIM at the same instant.
private fun jitterMs() = Random.nextLong(0, 51)

private suspend fun recoverLeftovers(redisClient: RedisClient, processingKey: String, maxAttempts: Int, metrics: CrawlerMetrics) {
    var recovered = 0
    while (true) {
        when (redisClient.reapOne(processingKey, maxAttempts) ?: break) {
            RequeueResult.DEAD_LETTERED -> metrics.recordDeadLettered()
            else -> recovered++
        }
    }
    metrics.recordLeftoversRecovered(recovered)
    if (recovered > 0) log.info("Recovered $recovered URLs left in $processingKey by a crashed process")
}

private suspend fun recoverFailedUrl(
    redisClient: RedisClient,
    processingKey: String,
    claim: Claim.Url,
    maxAttempts: Int,
    metrics: CrawlerMetrics,
) {
    try {
        val result = redisClient.retryFailed(processingKey, claim.host, claim.url, maxAttempts)
        metrics.recordRetry(result)
        if (result == RequeueResult.DEAD_LETTERED) {
            metrics.recordDeadLettered()
            log.warn("${claim.url} failed more than $maxAttempts times, moved to ${RedisKeys.DEAD}")
        }
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        // Redis unreachable: the URL stays in the processing list until the shutdown drain or the next start.
        log.error("could not requeue ${claim.url} after a failure", e)
    }
}

data class FetchedPage(val finalUrl: String, val html: String)

// The network step, injectable so tests need no network. null = no usable HTML page (non-200, not HTML, error).
// The one client for robots.txt and pages, so both carry the same User-Agent and timeouts.
fun crawlerHttpClient(engine: HttpClientEngine, userAgent: String, requestTimeoutMs: Long) = HttpClient(engine) {
    install(HttpTimeout) {
        connectTimeoutMillis = 5_000    // connecting to the server
        socketTimeoutMillis  = 10_000   // max silence between two data packets
        requestTimeoutMillis = requestTimeoutMs
    }
    install(UserAgent) { agent = userAgent }
}

fun interface PageFetcher {
    suspend fun fetch(url: String): FetchedPage?
}

class HttpPageFetcher(private val client: HttpClient, private val metrics: CrawlerMetrics) : PageFetcher {
    override suspend fun fetch(url: String) = fetchPage(url, client, metrics)
}

class CrawlContext(
    val redis: RedisClient,
    val robots: RobotsTxtService,
    val fetcher: PageFetcher,
    val savePage: suspend (url: String, title: String, content: String) -> Unit,
    val metrics: CrawlerMetrics,
    val minCrawlDelayMs: Long,
    val maxCrawlDelayMs: Long,
)

// Handles one claimed URL. Everything that talks to the host (robots.txt, the page) happens while holding the
// host's slot, and the slot is released right after the network part, before parsing and saving, so the
// next request to the host can start as soon as its crawl delay has passed. The release is in a finally under
// NonCancellable, so it runs exactly once per claim on every path: success, failure, disallowed, cancellation.
suspend fun processUrl(claim: Claim.Url, workerId: String, ctx: CrawlContext) {
    val start = System.nanoTime()
    val result = try {
        handleUrl(claim, workerId, ctx, start)
    } catch (e: CancellationException) {
        throw e                                              // shutdown: not an outcome of the URL
    } catch (e: Exception) {
        ctx.metrics.recordUrl(UrlResult.ERROR, System.nanoTime() - start)
        throw e
    }
    ctx.metrics.recordUrl(result, System.nanoTime() - start)
}

private suspend fun handleUrl(claim: Claim.Url, workerId: String, ctx: CrawlContext, slotStart: Long): UrlResult {
    var requestedHost = false            // did this slot send any request to the host?
    var robotsDelayMs: Long? = null

    val page = try {
        val policy = ctx.robots.policyFor(claim.url, claim.host) { requestedHost = true }
        robotsDelayMs = policy?.crawlDelayMs
        val decision = when {
            policy == null -> RobotsDecision.UNAVAILABLE
            ctx.robots.isAllowed(policy, claim.url) -> RobotsDecision.ALLOWED
            else -> RobotsDecision.DISALLOWED
        }
        ctx.metrics.recordRobotsDecision(decision)
        if (decision == RobotsDecision.DISALLOWED) return UrlResult.DISALLOWED
        requestedHost = true
        ctx.fetcher.fetch(claim.url)
    } finally {
        withContext(NonCancellable) {
            val delayMs = if (requestedHost) cooldownMs(claim.host, robotsDelayMs, ctx) else 0L
            releaseSlot(claim.host, workerId, delayMs, slotStart, ctx)
        }
    }

    val parsed = page?.let { parseHtml(it, claim.url, ctx.metrics) } ?: return UrlResult.NO_PAGE
    // Redirects are followed: remember the final URL so a link to it isn't crawled again.
    if (parsed.urlFinal != claim.url) normalizeUrl(parsed.urlFinal)?.let { ctx.redis.markVisitedIfNew(it.url) }

    val saved = try {
        ctx.metrics.timeIndex { ctx.savePage(claim.url, parsed.title, parsed.content) }
        true
    }
    catch (e: CancellationException){
        throw e
    }
    catch (e: Exception) {
        log.error("Could not save ${claim.url}", e)
        ctx.metrics.recordIndexError()
        false
    }

    // Normalise every link (skips mailto:, javascript:, malformed hrefs) and hand them all to ENQUEUE at once:
    // it checks scope and visited atomically. No robots check here; that happens inside each host's slot.
    val links = parsed.links.mapNotNull { normalizeUrl(it) }.distinctBy { it.url }
    if (links.isNotEmpty()) ctx.metrics.recordEnqueue(ctx.redis.enqueue(links))
    return if (saved) UrlResult.SAVED else UrlResult.ERROR
}

// robots.txt Crawl-delay if it set one, else our minimum; always within [min, max].
private fun cooldownMs(host: String, robotsDelayMs: Long?, ctx: CrawlContext): Long {
    val wanted = robotsDelayMs ?: ctx.minCrawlDelayMs
    if (wanted > ctx.maxCrawlDelayMs) {
        ctx.metrics.recordCooldownCapped()
        log.info("$host asks for a crawl delay of $wanted ms; capped at ${ctx.maxCrawlDelayMs} ms")
    }
    return wanted.coerceIn(ctx.minCrawlDelayMs, ctx.maxCrawlDelayMs)
}

private suspend fun releaseSlot(host: String, workerId: String, delayMs: Long, slotStartNanos: Long, ctx: CrawlContext) {
    ctx.metrics.recordSlot(System.nanoTime() - slotStartNanos)
    if (!ctx.redis.release(host, workerId, delayMs)) {
        // Our hold expired during the slot and someone else may own the host now: their cooldown stands.
        ctx.metrics.recordReleaseFenced()
        log.warn("worker $workerId: hold on $host expired before release")
    }
}

suspend fun Parser(url: String, client: HttpClient, metrics: CrawlerMetrics): Parsed_pages? {
    val fetched = fetchPage(url, client, metrics) ?: return null      // network step, records its own metric
    return parseHtml(fetched, url, metrics)
}

private suspend fun parseHtml(fetched: FetchedPage, url: String, metrics: CrawlerMetrics): Parsed_pages? {
    val start = System.nanoTime()
    return try {
        withContext(Dispatchers.Default) {
            val doc = Jsoup.parse(fetched.html, fetched.finalUrl)
            Parsed_pages(
                title = doc.title(),
                urlFinal = fetched.finalUrl,
                content = doc.body().text().take(100_000),
                links = doc.select("a[href]").map { it.attr("abs:href") }.filter { it.isNotEmpty() }
            )
        }
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        log.warn("Failed to parse $url", e)
        null
    } finally {
        metrics.recordParse(System.nanoTime() - start)
    }
}

private suspend fun fetchPage(url: String, client: HttpClient, metrics: CrawlerMetrics): FetchedPage? {
    val start = System.nanoTime()
    return try {
        val (outcome, page) = client.prepareGet(url) {
            header(HttpHeaders.Accept, "text/html")
        }.execute { response ->
            val status = response.status.value
            val contentType = response.contentType()
            when {
                status in 300..399 -> FetchOutcome.HTTP_3XX_OTHER to null    // a redirect the client did not follow
                status in 400..499 -> FetchOutcome.HTTP_4XX to null
                status >= 500 -> FetchOutcome.HTTP_5XX to null
                status != 200 || contentType == null || !contentType.match(ContentType.Text.Html) ->
                    FetchOutcome.NOT_HTML to null
                else -> {
                    // Read as bytes to measure the size, then decode as bodyAsText would.
                    val bytes = response.bodyAsBytes()
                    metrics.recordPageBytes(bytes.size)
                    FetchOutcome.SUCCESS to FetchedPage(response.request.url.toString(), String(bytes, response.charset() ?: Charsets.UTF_8))
                }
            }
        }
        // Exactly one record per fetch, on the normal path
        metrics.recordFetch(outcome, System.nanoTime() - start)
        page
    } catch (e: CancellationException) {
        throw e                                              // shutdown: don't record
    } catch (e: Exception) {
        val outcome = when (e) {
            is HttpRequestTimeoutException,
            is ConnectTimeoutException,
            is SocketTimeoutException -> FetchOutcome.TIMEOUT
            is SendCountExceedException -> FetchOutcome.HTTP_3XX_OTHER    // too many redirects
            else -> FetchOutcome.NETWORK_ERROR
        }
        metrics.recordFetch(outcome, System.nanoTime() - start)
        null
    }
}
