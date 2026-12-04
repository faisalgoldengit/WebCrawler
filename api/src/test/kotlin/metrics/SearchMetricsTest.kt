package org.example.api.metrics

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.runBlocking
import org.example.api.search.SearchPage
import org.example.api.search.SearchRepository
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class SearchMetricsTest {
    private val registry = SimpleMeterRegistry()
    private val metrics = SearchMetrics(registry)

    private fun countTimer(terms: String) = registry.timer("search.db.count", "terms", terms)
    private fun hitsTimer(terms: String) = registry.timer("search.db.hits", "terms", terms)

    @Test
    fun `every meter is registered at zero, with only the fixed terms tags`() {
        assertEquals(setOf("search.db.count", "search.db.hits", "search.matches", "search.results.empty"),
            registry.meters.map { it.id.name }.toSet())
        val terms = registry.meters.mapNotNull { it.id.getTag("terms") }.toSet()
        assertEquals(setOf("1", "2", "3plus"), terms)
        assertTrue(registry.meters.all { !it.id.description.isNullOrBlank() })
    }

    @Test
    fun `queries are bucketed by number of terms, never by their text`() {
        metrics.timeCount("love") { 1 }
        metrics.timeCount("  love   life ") { 1 }
        metrics.timeHits("to be or not") { 1 }

        assertEquals(1, countTimer("1").count())
        assertEquals(1, countTimer("2").count())
        assertEquals(1, hitsTimer("3plus").count())
        assertEquals(0, hitsTimer("1").count())
    }

    @Test
    fun `a failing query is still timed`() {
        assertFailsWith<IllegalStateException> { metrics.timeCount("love") { error("db down") } }
        assertEquals(1, countTimer("1").count())
    }

    @Test
    fun `matches are recorded, and zero matches count as an empty result`() {
        metrics.recordMatches(12)
        metrics.recordMatches(0)

        assertEquals(2, registry.summary("search.matches").count())
        assertEquals(12.0, registry.summary("search.matches").totalAmount())
        assertEquals(1.0, registry.counter("search.results.empty").count())
    }

    @Test
    fun `measured repository records what each search matched`() = runBlocking {
        val inner = object : SearchRepository {
            override suspend fun search(query: String, limit: Int, offset: Int) =
                SearchPage(total = if (query == "none") 0 else 3, hits = emptyList())
        }
        val repo = MeasuredSearchRepository(inner, metrics)

        repo.search("love", 10, 0)
        repo.search("none", 10, 0)

        assertEquals(2, registry.summary("search.matches").count())
        assertEquals(1.0, registry.counter("search.results.empty").count())
    }
}
