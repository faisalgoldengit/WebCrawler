package org.example

import io.ktor.client.HttpClient
import io.ktor.client.engine.cio.CIO
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ParserTest {
    private fun fakeClient(body:String,type: ContentType= ContentType.Text.Html,status: HttpStatusCode = HttpStatusCode.OK)=
        HttpClient(MockEngine{respond(body,status,headersOf(HttpHeaders.ContentType,type.toString()))})

    @Test
    fun `extracts title,text and absolute links`()=runTest{

        val html = """<html><head><title>Hi</title></head>
                      <body>Hello <a href="/next">n</a> <a href="https://x.com/y">y</a></body></html>""".trimIndent()

        val page = Parser("https://site.com/start", fakeClient(html), testMetrics())!!

        assertNotNull(page)

        assertEquals("Hi", page.title)
        assertTrue(page.content.contains("Hello"))
        assertEquals(listOf("https://site.com/next", "https://x.com/y"), page.links)


    }

    @Test
    fun `non-html responses are skipped`() = runTest {
        assertNull(Parser("https://site.com/a.pdf", fakeClient("%PDF", ContentType.Application.Pdf), testMetrics()))
    }

    @Test
    fun `404 returns null`() = runTest {
        assertNull(Parser("https://site.com/missing", fakeClient("", status = HttpStatusCode.NotFound), testMetrics()))
    }
}
