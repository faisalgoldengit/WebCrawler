package org.example.api

import io.ktor.client.HttpClient
import io.ktor.client.call.body
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.serialization.kotlinx.json.json
import io.ktor.server.testing.testApplication
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * HTTP-level tests. testApplication {} starts the real Ktor pipeline (plugins, routing, JSON,
 * StatusPages) in memory -- no Netty, no network port -- and `client` sends requests straight
 * into it. Only the repositories are fakes.
 */
class ApiTest {

    private val samplePages = listOf(
        SearchHit("https://quotes.toscrape.com/tag/love/", "Quotes about love", "...<b>love</b>...", 0.9),
        SearchHit("https://quotes.toscrape.com/tag/life/", "Quotes about life and love", "...", 0.5),
        SearchHit("https://quotes.toscrape.com/tag/humor/", "Humor", "...", 0.1),
    )

    /**
     * Boots apiModule() with the given fakes and hands the test a JSON-capable client.
     * Defaults keep each test focused on the one dependency it cares about.
     */
    private fun apiTest(
        search: FakeSearchRepository = FakeSearchRepository(samplePages),
        stats: FakeStatsRepository = FakeStatsRepository(),
        seeds: FakeSeedQueue = FakeSeedQueue(),
        block: suspend (HttpClient) -> Unit,
    ) = testApplication {
        application { apiModule(search, stats, seeds,) }
        val client = createClient {
            install(ContentNegotiation) { json() }   // client-side JSON so we can use body<T>()
        }
        block(client)
    }

    private suspend fun HttpResponse.error(): ErrorResponse = body()

    // ---------- /health ----------

    @Test
    fun `health returns UP`() = apiTest { client ->
        val response = client.get("/health")
        assertEquals(HttpStatusCode.OK, response.status)
        assertEquals(HealthResponse("UP"), response.body())
    }

    // ---------- /api/v1/search ----------

    @Test
    fun `search returns matching pages with defaults`() {
        val search = FakeSearchRepository(samplePages)
        apiTest(search = search) { client ->
            val response = client.get("/api/v1/search?q=love")
            assertEquals(HttpStatusCode.OK, response.status)

            val body: SearchResponse = response.body()
            assertEquals("love", body.query)
            assertEquals(2, body.total)
            assertEquals(listOf(samplePages[0], samplePages[1]), body.results)
            // Defaults were applied before reaching the repository.
            assertEquals(FakeSearchRepository.Call("love", DEFAULT_LIMIT, 0), search.calls.single())
        }
    }

    @Test
    fun `search passes limit and offset through and trims the query`() {
        val search = FakeSearchRepository(samplePages)
        apiTest(search = search) { client ->
            val body: SearchResponse = client.get("/api/v1/search?q=%20love%20&limit=1&offset=1").body()
            assertEquals(2, body.total)                        // total ignores paging
            assertEquals(listOf(samplePages[1]), body.results)  // second match only
            assertEquals(1, body.limit)
            assertEquals(1, body.offset)
            assertEquals(FakeSearchRepository.Call("love", 1, 1), search.calls.single())
        }
    }

    @Test
    fun `search without q is a 400 and never reaches the repository`() {
        val search = FakeSearchRepository(samplePages)
        apiTest(search = search) { client ->
            val response = client.get("/api/v1/search")
            assertEquals(HttpStatusCode.BadRequest, response.status)
            val error = response.error()
            assertEquals("invalid_parameter", error.error)
            assertEquals(listOf("q is required"), error.details)
            assertTrue(search.calls.isEmpty())
        }
    }

    @Test
    fun `search with blank q is a 400`() = apiTest { client ->
        assertEquals(HttpStatusCode.BadRequest, client.get("/api/v1/search?q=%20%20").status)
    }

    @Test
    fun `search reports every bad parameter at once`() = apiTest { client ->
        val response = client.get("/api/v1/search?q=love&limit=abc&offset=-1")
        assertEquals(HttpStatusCode.BadRequest, response.status)
        assertEquals(
            listOf("limit must be an integer between 1 and $MAX_LIMIT", "offset must be an integer >= 0"),
            response.error().details,
        )
    }

    @Test
    fun `search rejects limit outside 1 to MAX_LIMIT`() = apiTest { client ->
        assertEquals(HttpStatusCode.BadRequest, client.get("/api/v1/search?q=a&limit=0").status)
        assertEquals(HttpStatusCode.BadRequest, client.get("/api/v1/search?q=a&limit=${MAX_LIMIT + 1}").status)
        assertEquals(HttpStatusCode.OK, client.get("/api/v1/search?q=a&limit=$MAX_LIMIT").status)
    }

    @Test
    fun `search rejects an overly long query`() = apiTest { client ->
        val response = client.get("/api/v1/search?q=${"a".repeat(MAX_QUERY_LENGTH + 1)}")
        assertEquals(HttpStatusCode.BadRequest, response.status)
    }

    @Test
    fun `repository failure becomes a JSON 500 without leaking internals`() {
        val search = FakeSearchRepository(failWith = IllegalStateException("password=hunter2 connection refused"))
        apiTest(search = search) { client ->
            val response = client.get("/api/v1/search?q=love")
            assertEquals(HttpStatusCode.InternalServerError, response.status)
            val error = response.error()
            assertEquals("internal_error", error.error)
            assertTrue("hunter2" !in error.message)
        }
    }

    // ---------- /api/v1/stats ----------

    @Test
    fun `stats returns the repository numbers`() {
        val stats = StatsResponse(
            pagesIndexed = 42, queueLength = 7, visitedUrls = 100, frontierSize = 7, hostsTracked = 3, hostsHeld = 1,
            claimed = 50, deadLettered = 2, inflight = 1, liveInstances = 2,
            topHosts = listOf(HostQueueResponse("a.test", 5), HostQueueResponse("b.test", 2)), topHostsTruncated = false,
        )
        apiTest(stats = FakeStatsRepository(stats)) { client ->
            val response = client.get("/api/v1/stats")
            assertEquals(HttpStatusCode.OK, response.status)
            assertEquals(stats, response.body())
        }
    }

    @Test
    fun `stats json keeps the old fields and has the frontier ones`() = apiTest { client ->
        val json = client.get("/api/v1/stats").bodyAsText()
        listOf(
            "pagesIndexed", "queueLength", "visitedUrls", "frontierSize", "hostsTracked", "hostsHeld", "claimed",
            "deadLettered", "inflight", "liveInstances", "topHosts", "topHostsTruncated",
        ).forEach { assertTrue("\"$it\"" in json, "missing $it in $json") }
    }

    // ---------- /api/v1/seeds ----------

    private suspend fun HttpClient.postSeeds(body: Any) = post("/api/v1/seeds") {
        contentType(ContentType.Application.Json)
        setBody(body)
    }

    @Test
    fun `seeds are normalised, enqueued and answered with 202`() {
        val seeds = FakeSeedQueue()
        apiTest(seeds = seeds) { client ->
            val response = client.postSeeds(SeedRequest(listOf("HTTPS://Quotes.ToScrape.com/page/2/#top", "https://example.com")))
            assertEquals(HttpStatusCode.Accepted, response.status)

            val expected = listOf("https://quotes.toscrape.com/page/2/", "https://example.com/")
            assertEquals(SeedResponse(accepted = expected, alreadySeen = emptyList()), response.body())
            assertEquals(expected, seeds.queued)
        }
    }

    @Test
    fun `already visited seeds are reported and not queued again`() {
        val seeds = FakeSeedQueue(alreadyVisited = setOf("https://quotes.toscrape.com/"))
        apiTest(seeds = seeds) { client ->
            val body: SeedResponse = client.postSeeds(SeedRequest(listOf("https://quotes.toscrape.com/", "https://quotes.toscrape.com/page/3/"))).body()
            assertEquals(listOf("https://quotes.toscrape.com/page/3/"), body.accepted)
            assertEquals(listOf("https://quotes.toscrape.com/"), body.alreadySeen)
            assertEquals(listOf("https://quotes.toscrape.com/page/3/"), seeds.queued)
        }
    }

    @Test
    fun `empty seed list fails validation`() {
        val seeds = FakeSeedQueue()
        apiTest(seeds = seeds) { client ->
            val response = client.postSeeds(SeedRequest(emptyList()))
            assertEquals(HttpStatusCode.BadRequest, response.status)
            val error = response.error()
            assertEquals("validation_failed", error.error)
            assertEquals(listOf("urls must contain at least one URL"), error.details)
            assertTrue(seeds.queued.isEmpty())
        }
    }

    @Test
    fun `non http urls fail validation with their index`() {
        val seeds = FakeSeedQueue()
        apiTest(seeds = seeds) { client ->
            val response = client.postSeeds(SeedRequest(listOf("https://ok.com", "ftp://files.com", "not a url")))
            assertEquals(HttpStatusCode.BadRequest, response.status)
            val details = response.error().details
            assertEquals(2, details.size)
            assertTrue(details[0].startsWith("urls[1]"))
            assertTrue(details[1].startsWith("urls[2]"))
            assertTrue(seeds.queued.isEmpty())   // all-or-nothing: the valid one isn't queued either
        }
    }

    @Test
    fun `too many seeds fail validation`() = apiTest { client ->
        val urls = (0..MAX_SEEDS_PER_REQUEST).map { "https://example.com/$it" }   // MAX + 1 URLs
        val response = client.postSeeds(SeedRequest(urls))
        assertEquals(HttpStatusCode.BadRequest, response.status)
        assertEquals(listOf("urls must contain at most $MAX_SEEDS_PER_REQUEST URLs"), response.error().details)
    }

    @Test
    fun `malformed json is a 400`() = apiTest { client ->
        val response = client.postSeeds("""{"urls": [""")   // a raw String body is sent as-is
        assertEquals(HttpStatusCode.BadRequest, response.status)
        assertEquals("bad_request", response.error().error)
    }

    @Test
    fun `missing urls field is a 400`() = apiTest { client ->
        val response = client.postSeeds("""{"links": ["https://example.com"]}""")
        assertEquals(HttpStatusCode.BadRequest, response.status)
    }

    // ---------- fallbacks ----------

    @Test
    fun `unknown path is a JSON 404`() = apiTest { client ->
        val response = client.get("/api/v1/nope")
        assertEquals(HttpStatusCode.NotFound, response.status)
        assertEquals("not_found", response.error().error)
    }
}
