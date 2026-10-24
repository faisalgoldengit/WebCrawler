package org.example
import io.ktor.client.*
import io.ktor.client.engine.cio.*
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.prepareGet
import io.ktor.client.statement.bodyAsText
import io.ktor.client.statement.request
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.http.headers
import jdk.internal.org.commonmark.parser.block.BlockContinue.finished
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import org.example.data.RedisClient
import org.example.data.db.DatabaseFactory
import org.example.data.repository.PageRepository
import org.jsoup.Jsoup
import java.net.URL
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration.Companion.milliseconds
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicBoolean


private val log = org.slf4j.LoggerFactory.getLogger("Crawler")   // you already have slf4j-simple


fun main() =runBlocking{
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Asia/Kolkata"))
    val config = Config.fromEnv()
    DatabaseFactory.init(config.dbUrl,config.dbUser,config.dbPassword)
    val client = HttpClient(CIO)
    val redisClient = RedisClient()
    val robotService = RobotsTxtService(redisClient,client)
    val running = java.util.concurrent.atomic.AtomicBoolean(true)
    val crawlJob = launch {LocalCrawler(config, client, redisClient, robotService, running)}

    Runtime.getRuntime().addShutdownHook(Thread {
        log.info("Shutdown requested, finishing in-flight pages...")
        running.set(false)
        runBlocking {
            val finished = withTimeoutOrNull(10_000) {crawlJob.join() }
            if(finished == null) crawlJob.cancelAndJoin()
        }

        client.close()
        redisClient.close()
        DatabaseFactory.close()
        log.info("Shutdown complete")
    })

    crawlJob.join()


}

data class Parsed_pages(val title:String,val urlFinal:String,val content:String,val links:List<String>)
suspend fun LocalCrawler(config:Config,
                         client: HttpClient,
                         redisClient: RedisClient,
                         robotService: RobotsTxtService,
                         running: AtomicBoolean)= supervisorScope{

        val queueKey = "crawler:queue"
        val start = "https://quotes.toscrape.com/"
        val startDomain = java.net.URI(start).host
        val TotalWorkers = 10
        // Clear state from previous runs FIRST, then seed the start URL.
        redisClient.delete(queueKey)
        redisClient.delete("visited:urls")

        PageRepository.clearAll() // THIS IS DONE ONLY FOR DEVELOPMENT SHOULD BE REMOVED LATER

        if(redisClient.markVisitedIfNew(start)){
            redisClient.pushUrl(queueKey,start)
        }
        val handler = CoroutineExceptionHandler { _, e -> log.error("worker died", e) }

        repeat(config.workers) {workerid->

            this.launch(Dispatchers.IO+handler){
                var idle=0
                while(running.get()){
                    try {
                        if(redisClient.VisitedSize()>1000) break
                        val url = redisClient.popUrlBlocking(queueKey, timeout = 10)
                        if(url == null){
                            if(++idle>5) break else continue
                        }
                        idle=0
                        processUrl(startDomain,url,queueKey, client, redisClient, robotService)
                    }
                    catch(e: CancellationException){throw e}
                    catch (e: Exception){
                        log.warn("worker $workerid failed on a URL", e)
                        delay(1000L.milliseconds)
                    }
                }
            }
        }
}


suspend fun processUrl(startDomain:String,url:String,queueKey:String,client:HttpClient,redisClient: RedisClient,robotService:RobotsTxtService){
    val domain = java.net.URI(url).host
    if(domain !=startDomain ){return}
    val crawlDelay = robotService.getCrawlDelayMs(domain)?:0L
    if(!redisClient.isDomainAvailable(domain,crawlDelay)){
        redisClient.pushUrl(queueKey,url)
        return
    }
    val parsedpage = Parser(url,client)?:return
    if(parsedpage.urlFinal!=url) redisClient.markVisitedIfNew(parsedpage.urlFinal)

    try {
        PageRepository.save(url,parsedpage.title,parsedpage.content)
    }
    catch (e:Exception){
        println("Database error")
    }

    parsedpage.links.forEach {
        // Skip mailto:, javascript:, malformed hrefs etc. instead of crashing the whole crawler
        val host = try { java.net.URI(it).takeIf { u -> u.scheme == "http" || u.scheme == "https" }?.host } catch (e: Exception) { null }
        if(host == startDomain && robotService.isAllowed(it)) {
            val newUrl = normalizeUrl(it)
            if (newUrl!=null && redisClient.markVisitedIfNew(newUrl)) {
                redisClient.pushUrl(queueKey, newUrl)
                println(newUrl)
            }
        }
    }
}
suspend fun Parser(url:String,client: HttpClient): Parsed_pages?{
    return try {
        client.prepareGet(url) {
            header(HttpHeaders.Accept, "text/html")
        }.execute() { response ->

            if (response.status != HttpStatusCode.OK){ return@execute null}
            val contentType = response.contentType()
            val finalUrl = response.request.url.toString()
            if (contentType == null || !contentType.match(ContentType.Text.Html)) {
                return@execute null
            }

            val htmlstring = response.bodyAsText()
            withContext(Dispatchers.Default){
                val doc = Jsoup.parse(htmlstring,finalUrl)
                Parsed_pages(
                    title = doc.title(),
                    urlFinal =finalUrl,
                    content = doc.body().text().take(100_000),
                    links=doc.select("a[href]").map { it.attr("abs:href") }.filter{it.isNotEmpty()}
                )

            }


        }
    }
    catch (e: Exception){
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