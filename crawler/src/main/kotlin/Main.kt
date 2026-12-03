package org.example

import io.ktor.client.*
import io.ktor.client.engine.cio.*
import io.ktor.client.network.sockets.ConnectTimeoutException
import io.ktor.client.plugins.*
import io.ktor.client.request.*
import io.ktor.client.statement.*
import io.ktor.http.*
import io.ktor.network.sockets.SocketTimeoutException
import kotlinx.coroutines.*
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import org.example.crawler.metrics.CrawlerMetrics
import org.example.crawler.metrics.FetchOutcome
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.example.data.RequeueResult
import org.example.data.db.DatabaseFactory
import org.example.data.repository.PageRepository
import org.example.metrics.createMeterRegistry
import org.example.metrics.startMetricsServer
import org.jsoup.Jsoup
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration.Companion.milliseconds


private val log = org.slf4j.LoggerFactory.getLogger("Crawler")   // you already have slf4j-simple


fun main() = runBlocking {
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Kolkata"))
    val config = Config.fromEnv()
    DatabaseFactory.init(config.dbUrl, config.dbUser, config.dbPassword)
    val client = HttpClient(CIO) {

        install(HttpTimeout) {
            connectTimeoutMillis = 5_000    // connecting to the server
            socketTimeoutMillis  = 10_000   // max silence between two data packets
            requestTimeoutMillis = 15_000
        }
    }
    // Every worker holds a pooled connection while blocked in BLMOVE; leave headroom for acks and the heartbeat.
    val redisClient = RedisClient(config.redisHost, config.redisPort, maxTotal = config.workers + 8)
    val robotService = RobotsTxtService(redisClient, client)
    val meterRegistry = createMeterRegistry("webcrawler-crawler")
    val processingKeys = (0 until config.workers).map { RedisKeys.processing(workerId(config.instanceId, it)) }
    val metrics = CrawlerMetrics(
        meterRegistry,
        queueSize = { redisClient.queueLength(RedisKeys.QUEUE) },
        inflight = { redisClient.processingLength(processingKeys) },
    )

    val port = System.getenv("METRICS_PORT")?.toInt() ?: 8081
    val metricsServer = startMetricsServer(meterRegistry, port)


    // First heartbeat before any worker takes a URL, so no reaper can mistake this instance for a dead one.
    redisClient.heartbeat(config.instanceId, config.heartbeatTtlMs)
    val heartbeatJob = launch(Dispatchers.IO) {
        runHeartbeat(redisClient, config.instanceId, config.heartbeatTtlMs, config.heartbeatIntervalMs)
    }
    val reaperJob = launch(Dispatchers.IO) {
        runReaper(redisClient, config.reaperIntervalMs, config.maxAttempts, metrics)
    }
    log.info("Crawler instance ${config.instanceId} started")

    val running = java.util.concurrent.atomic.AtomicBoolean(true)
    val crawlJob = launch { LocalCrawler(config, client, redisClient, robotService, running, metrics) }

    Runtime.getRuntime().addShutdownHook(Thread {
        log.info("Shutdown requested, finishing in-flight pages...")
        running.set(false)
        runBlocking {
            val finished = withTimeoutOrNull(10_000) { crawlJob.join() }
            if (finished == null) crawlJob.cancelAndJoin()
            heartbeatJob.cancelAndJoin()
            reaperJob.cancelAndJoin()

            // Every worker has stopped, so nothing can take or ack a URL any more. Give back what cancelled
            // workers still held now instead of waiting for another instance's reaper, without counting an
            // attempt (shutdown is not the URL's fault). Heartbeat goes last so no reaper races the drain.
            // If this hook is killed midway, the heartbeat expires and the reapers recover the rest.
            try {
                val returned = processingKeys.sumOf { redisClient.drainProcessing(RedisKeys.QUEUE, it) }
                if (returned > 0) log.info("Returned $returned in-flight URLs to the queue")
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

data class Parsed_pages(val title: String, val urlFinal: String, val content: String, val links: List<String>)

suspend fun LocalCrawler(
    config: Config,
    client: HttpClient,
    redisClient: RedisClient,
    robotService: RobotsTxtService,
    running: AtomicBoolean,
    metrics: CrawlerMetrics
) = supervisorScope {

    val queueKey = RedisKeys.QUEUE
    val start = "https://quotes.toscrape.com/"
    val startDomain = java.net.URI(start).host


    if (redisClient.markVisitedIfNew(start)) {
        redisClient.pushUrl(queueKey, start)
    }
    val handler = CoroutineExceptionHandler { _, e -> log.error("worker died", e) }

    repeat(config.workers) { n ->
        val workerId = workerId(config.instanceId, n)
        val processingKey = RedisKeys.processing(workerId)

        this.launch(Dispatchers.IO + handler) {
            runWorker(workerId, redisClient, running, config.maxPages, config.maxAttempts, metrics) { url ->
                processUrl(startDomain, url, queueKey, processingKey, client, redisClient, robotService, metrics)
            }
        }
    }
}

// The processing list of worker n is RedisKeys.processing(workerId(instanceId, n)).
fun workerId(instanceId: String, n: Int) = "$instanceId:$n"

// DONE: the URL is finished for good (saved, skipped, disallowed, non-HTML or fetch failed).
// REQUEUED: it was put back in the queue (domain rate-limited) and its crash counter must be kept.
enum class UrlOutcome { DONE, REQUEUED }

// One worker owns one processing list and handles one URL at a time, so that list holds at most one URL.
//
// At-least-once delivery: a URL leaves the processing list only when `process` has returned. A URL can
// therefore be crawled twice (process killed after saving but before the ack, cancellation landing between
// `process` returning and the ack, or a slow instance missing its heartbeat and being reaped). That is
// accepted because PageRepository.save is an upsert on the unique url column.
suspend fun runWorker(
    workerId: String,
    redisClient: RedisClient,
    running: AtomicBoolean,
    maxPages: Int,
    maxAttempts: Int,
    metrics: CrawlerMetrics,
    pollTimeoutSec: Int = 10,
    process: suspend (url: String) -> UrlOutcome,
) {
    val queueKey = RedisKeys.QUEUE
    val processingKey = RedisKeys.processing(workerId)

    // A URL left over from an earlier process with the same instance id: give it back before taking new work.
    redisClient.drainProcessing(queueKey, processingKey)

    var idle = 0
    while (running.get()) {
        var url: String? = null
        try {
            if (redisClient.VisitedSize() > maxPages) break
            val taken = redisClient.takeUrl(queueKey, processingKey, pollTimeoutSec)
            if (taken == null) {
                if (++idle > 5) break else continue
            }
            url = taken
            idle = 0
            val outcome = process(taken)
            // Only reached when processing really finished. NonCancellable so a URL that did finish is
            // still acked if cancellation arrives right now.
            withContext(NonCancellable) {
                redisClient.ackUrl(processingKey, taken, clearAttempts = outcome == UrlOutcome.DONE)
            }
        } catch (e: CancellationException) {
            // Cancellation is not completion: the URL stays in the processing list and the shutdown
            // drain (or, if the process dies first, another instance's reaper) puts it back in the queue.
            throw e
        } catch (e: Exception) {
            log.warn("worker $workerId failed on a URL", e)
            // This instance is alive, so the reaper would never reclaim the URL: give it back now.
            if (url != null) recoverFailedUrl(redisClient, queueKey, processingKey, url, maxAttempts, metrics)
            delay(1000L.milliseconds)
        }
    }
}

private suspend fun recoverFailedUrl(
    redisClient: RedisClient,
    queueKey: String,
    processingKey: String,
    url: String,
    maxAttempts: Int,
    metrics: CrawlerMetrics,
) {
    try {
        if (redisClient.retryFailed(queueKey, processingKey, url, maxAttempts) == RequeueResult.DEAD_LETTERED) {
            metrics.recordDeadLettered()
            log.warn("$url failed more than $maxAttempts times, moved to ${RedisKeys.DEAD}")
        }
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        // Redis unreachable: the URL stays in the processing list until the shutdown drain or the next start.
        log.error("could not requeue $url after a failure", e)
    }
}


suspend fun processUrl(
    startDomain: String,
    url: String,
    queueKey: String,
    processingKey: String,
    client: HttpClient,
    redisClient: RedisClient,
    robotService: RobotsTxtService,
    metrics: CrawlerMetrics
): UrlOutcome {
    val domain = java.net.URI(url).host
    if (domain != startDomain) {
        return UrlOutcome.DONE
    }
    val crawlDelay = robotService.getCrawlDelayMs(domain) ?: 0L //Get crawl delay time


    if (!redisClient.isDomainAvailable(domain, crawlDelay)) {
        // Back to the queue and out of the processing list in one transaction: never in neither list.
        redisClient.requeueRateLimited(queueKey, processingKey, url)
        return UrlOutcome.REQUEUED
    }
    val parsedpage = Parser(url, client, metrics) ?: return UrlOutcome.DONE
    if (parsedpage.urlFinal != url) redisClient.markVisitedIfNew(parsedpage.urlFinal)

    try {
        metrics.timeIndex { PageRepository.save(url, parsedpage.title, parsedpage.content) }
    }
    catch (e: CancellationException){
        throw e
    }
    catch (e: Exception) {
        println("Database error")
    }

    parsedpage.links.forEach {
        // Skip mailto:, javascript:, malformed hrefs etc. instead of crashing the whole crawler
        val host = try {
            java.net.URI(it).takeIf { u -> u.scheme == "http" || u.scheme == "https" }?.host
        } catch (e: Exception) {
            null
        }
        if (host == startDomain && robotService.isAllowed(it)) {
            val newUrl = normalizeUrl(it)
            if (newUrl != null && redisClient.markVisitedIfNew(newUrl)) {
                redisClient.pushUrl(queueKey, newUrl)
                println(newUrl)
            }
        }
    }
    return UrlOutcome.DONE
}



private data class FetchedPage(val finalUrl: String, val html: String)

suspend fun Parser(url: String, client: HttpClient, metrics: CrawlerMetrics): Parsed_pages? {
    val fetched = fetchPage(url, client, metrics) ?: return null      // network step, records its own metric

    //Parsing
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
    }
}

private suspend fun fetchPage(url: String, client: HttpClient, metrics: CrawlerMetrics): FetchedPage? {
    val start = System.nanoTime()
    return try {
        val page = client.prepareGet(url) {
            header(HttpHeaders.Accept, "text/html")
        }.execute { response ->
            val contentType = response.contentType()
            if (response.status != HttpStatusCode.OK ||
                contentType == null || !contentType.match(ContentType.Text.Html)
            ) {
                null
            } else {
                FetchedPage(response.request.url.toString(), response.bodyAsText())
            }
        }
        // Exactly one record per fetch, on the normal path
        metrics.recordFetch(
            if (page != null) FetchOutcome.SUCCESS else FetchOutcome.ERROR,
            System.nanoTime() - start
        )
        page
    } catch (e: CancellationException) {
        throw e                                              // shutdown: don't record
    } catch (e: Exception) {
        val outcome = when (e) {
            is HttpRequestTimeoutException,
            is ConnectTimeoutException,
            is SocketTimeoutException -> FetchOutcome.TIMEOUT
            else -> FetchOutcome.ERROR
        }
        metrics.recordFetch(outcome, System.nanoTime() - start)
        null
    }
}

fun normalizeUrl(url: String): String? {
    return url.trim()
        .toHttpUrlOrNull()
        ?.newBuilder()
        ?.fragment(null)
        ?.build()
        ?.toString()
}