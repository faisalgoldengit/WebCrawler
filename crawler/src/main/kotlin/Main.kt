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
    val redisClient = RedisClient()
    val robotService = RobotsTxtService(redisClient, client)
    val meterRegistry = createMeterRegistry("webcrawler-crawler")
    val metrics = CrawlerMetrics(meterRegistry) {
        redisClient.queueLength(RedisKeys.QUEUE)

    }

    val port = System.getenv("METRICS_PORT")?.toInt() ?: 8081
    val metricsServer = startMetricsServer(meterRegistry, port)


    val running = java.util.concurrent.atomic.AtomicBoolean(true)
    val crawlJob = launch { LocalCrawler(config, client, redisClient, robotService, running, metrics) }

    Runtime.getRuntime().addShutdownHook(Thread {
        log.info("Shutdown requested, finishing in-flight pages...")
        running.set(false)
        runBlocking {
            val finished = withTimeoutOrNull(10_000) { crawlJob.join() }
            if (finished == null) crawlJob.cancelAndJoin()
        }

        metricsServer.stop(0)
        meterRegistry.close()
        client.close()
        redisClient.close()
        DatabaseFactory.close()
        log.info("Shutdown complete")
    })

    crawlJob.join()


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
    val TotalWorkers = 10


//    redisClient.delete(queueKey)
//    redisClient.delete(RedisKeys.VISITED)
//    PageRepository.clearAll() // THIS IS DONE ONLY FOR DEVELOPMENT SHOULD BE REMOVED LATER


    if (redisClient.markVisitedIfNew(start)) {
        redisClient.pushUrl(queueKey, start)
    }
    val handler = CoroutineExceptionHandler { _, e -> log.error("worker died", e) }

    repeat(config.workers) { workerid ->

        this.launch(Dispatchers.IO + handler) {
            var idle = 0

            while (running.get()) {

                try {
                    if (redisClient.VisitedSize() > 1000) break
                    val url = redisClient.popUrlBlocking(queueKey, timeout = 10)
                    if (url == null) {
                        if (++idle > 5) break else continue
                    }
                    idle = 0
                    processUrl(startDomain, url, queueKey, client, redisClient, robotService, metrics)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    log.warn("worker $workerid failed on a URL", e)
                    delay(1000L.milliseconds)
                }
            }
        }
    }
}


suspend fun processUrl(
    startDomain: String,
    url: String,
    queueKey: String,
    client: HttpClient,
    redisClient: RedisClient,
    robotService: RobotsTxtService,
    metrics: CrawlerMetrics
) {
    val domain = java.net.URI(url).host
    if (domain != startDomain) {
        return
    }
    val crawlDelay = robotService.getCrawlDelayMs(domain) ?: 0L
    if (!redisClient.isDomainAvailable(domain, crawlDelay)) {
        redisClient.pushUrl(queueKey, url)
        return
    }
    val parsedpage = Parser(url, client, metrics) ?: return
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