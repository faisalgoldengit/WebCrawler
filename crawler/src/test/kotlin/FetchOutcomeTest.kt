package org.example

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.io.IOException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

// One fetch through the real client setup on a mock engine: exactly one record, under the right outcome.
class FetchOutcomeTest {
    private val registry = SimpleMeterRegistry()
    private val metrics = testMetrics(registry)

    private fun fetch(handler: suspend MockRequestHandleScope.() -> HttpResponseData) = runBlocking {
        val client = crawlerHttpClient(MockEngine { handler() }, "TestBot/1.0 (+https://example.com)", requestTimeoutMs = 200)
        HttpPageFetcher(client, metrics).fetch("https://a.test/page")
    }

    private fun MockRequestHandleScope.html(status: HttpStatusCode, type: String = "text/html") =
        respond(SIMPLE_HTML, status, headersOf(HttpHeaders.ContentType, type))

    private fun assertOnlyOutcome(outcome: String) {
        val counts = registry.find("crawler.pages.crawled").counters().associate { it.id.getTag("outcome")!! to it.count() }
        assertEquals(mapOf(outcome to 1.0), counts.filterValues { it > 0 })
        assertEquals(1, registry.timer("crawler.fetch.duration", "outcome", outcome).count())
    }

    @Test
    fun `200 html is a success and its size is recorded`() {
        assertNotNull(fetch { html(HttpStatusCode.OK) })
        assertOnlyOutcome("success")
        assertEquals(SIMPLE_HTML.toByteArray().size.toDouble(), registry.summary("crawler.page.bytes").totalAmount())
    }

    @Test
    fun `4xx and 5xx`() {
        assertNull(fetch { html(HttpStatusCode.NotFound) })
        assertNull(fetch { html(HttpStatusCode.ServiceUnavailable) })
        assertEquals(1.0, registry.counter("crawler.pages.crawled", "outcome", "http_4xx").count())
        assertEquals(1.0, registry.counter("crawler.pages.crawled", "outcome", "http_5xx").count())
        assertEquals(0L, registry.summary("crawler.page.bytes").count())
    }

    @Test
    fun `a 3xx the client did not follow`() {
        assertNull(fetch { html(HttpStatusCode.NotModified) })
        assertOnlyOutcome("http_3xx_other")
    }

    @Test
    fun `endless redirects count as 3xx`() {
        assertNull(fetch { respond("", HttpStatusCode.Found, headersOf(HttpHeaders.Location, "https://a.test/page")) })
        assertOnlyOutcome("http_3xx_other")
    }

    @Test
    fun `not html, or a 2xx other than 200`() {
        assertNull(fetch { html(HttpStatusCode.OK, "application/pdf") })
        assertNull(fetch { html(HttpStatusCode.NoContent) })
        assertEquals(2.0, registry.counter("crawler.pages.crawled", "outcome", "not_html").count())
    }

    @Test
    fun `timeout`() {
        assertNull(fetch { delay(5_000); html(HttpStatusCode.OK) })
        assertOnlyOutcome("timeout")
    }

    @Test
    fun `network error`() {
        assertNull(fetch { throw IOException("connection reset") })
        assertOnlyOutcome("network_error")
    }
}
