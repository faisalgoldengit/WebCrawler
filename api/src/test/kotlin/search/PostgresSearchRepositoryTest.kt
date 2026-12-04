package org.example.api.search

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.test.runTest
import org.example.api.metrics.SearchMetrics
import org.example.data.db.DatabaseFactory
import org.example.data.repository.PageRepository
import org.jetbrains.exposed.sql.transactions.transaction
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Runs the real SQL against a throwaway Postgres in Docker, because a fake can't tell us whether
 * plainto_tsquery / ts_rank / ts_headline / LIMIT-OFFSET actually behave as intended.
 * Skipped (not failed) when Docker isn't running.
 */
@Testcontainers(disabledWithoutDocker = true)
class PostgresSearchRepositoryTest {

    companion object {
        @Container @JvmStatic
        val postgres = PostgreSQLContainer("postgres:16-alpine")

        @BeforeAll @JvmStatic
        fun connect() {
            DatabaseFactory.init(postgres.jdbcUrl, postgres.username, postgres.password)   // also runs Flyway
        }
    }

    private val registry = SimpleMeterRegistry()
    private val repo by lazy { PostgresSearchRepository(DatabaseFactory.dataSource, SearchMetrics(registry)) }

    @BeforeTest
    fun seedPages() = runTest {
        transaction(DatabaseFactory.db) { exec("TRUNCATE pages RESTART IDENTITY") }
        PageRepository.save("https://a.com/love", "Love quotes", "All you need is love. Love is patient.")
        PageRepository.save("https://a.com/life", "Life quotes", "Life is what happens; love mentioned once.")
        PageRepository.save("https://a.com/cats", "Cats", "Nothing about the search word here.")
    }

    @Test
    fun `finds matching pages ranked by relevance with highlighted snippets`() = runTest {
        val page = repo.search("love", limit = 10, offset = 0)

        assertEquals(2, page.total)
        assertEquals(listOf("https://a.com/love", "https://a.com/life"), page.hits.map { it.url })  // title match ranks higher
        assertTrue(page.hits[0].rank >= page.hits[1].rank)
        assertTrue("<b>" in page.hits[0].snippet)
    }

    @Test
    fun `count and hits queries are timed separately, tagged by number of terms`() = runTest {
        repo.search("love", limit = 10, offset = 0)
        repo.search("love life", limit = 10, offset = 0)

        assertEquals(1, registry.timer("search.db.count", "terms", "1").count())
        assertEquals(1, registry.timer("search.db.hits", "terms", "1").count())
        assertEquals(1, registry.timer("search.db.count", "terms", "2").count())
        assertEquals(1, registry.timer("search.db.hits", "terms", "2").count())
    }

    @Test
    fun `limit and offset page through results while total stays the same`() = runTest {
        val second = repo.search("love", limit = 1, offset = 1)
        assertEquals(2, second.total)
        assertEquals(listOf("https://a.com/life"), second.hits.map { it.url })
    }

    @Test
    fun `stemming matches word variants`() = runTest {
        assertEquals(1, repo.search("happening", limit = 10, offset = 0).total)   // "happening" ~ "happens"
    }

    @Test
    fun `user punctuation is treated as text, not SQL or tsquery syntax`() = runTest {
        // to_tsquery would throw on "&" / "!"; a non-parameterized query would break on the quote.
        val page = repo.search("love & ! ' ; DROP TABLE pages; --", limit = 10, offset = 0)
        assertEquals(0, page.total)   // plainto_tsquery ANDs every word; "drop"/"table" never appear

        // ...and the table is untouched.
        val rows = transaction(DatabaseFactory.db) {
            exec("SELECT count(*) FROM pages") { rs -> rs.next(); rs.getLong(1) }
        }
        assertEquals(3L, rows)
    }

    @Test
    fun `stop-word-only query returns nothing instead of failing`() = runTest {
        assertEquals(0, repo.search("the", limit = 10, offset = 0).total)   // "the" -> empty tsquery
    }
}
