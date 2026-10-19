package org.example.api.search

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.example.api.SearchHit
import javax.sql.DataSource

/**
 * What the HTTP layer needs from search. Routes only depend on this interface, so tests can pass
 * a fake implementation and run without a database.
 */
interface SearchRepository {
    /** Returns one page of hits for [query], best match first, plus the total match count. */
    suspend fun search(query: String, limit: Int, offset: Int): SearchPage
}

data class SearchPage(val total: Long, val hits: List<SearchHit>)

/**
 * Postgres full-text search over the `pages` table the crawler fills.
 *
 * The table has a generated `search_vector` column (title weighted 'A', content 'B') with a GIN
 * index (see core's V1__create_pages.sql), so `search_vector @@ query` is an index lookup.
 *
 * @param dataSource the shared HikariCP pool from DatabaseFactory. We borrow one connection per
 *   request and give it back (`use {}`) as soon as the query is done.
 */
class PostgresSearchRepository(private val dataSource: DataSource) : SearchRepository {

    override suspend fun search(query: String, limit: Int, offset: Int): SearchPage =
        // JDBC calls block the thread until Postgres answers. Running them on Dispatchers.IO keeps
        // Netty's few event-loop threads free to accept other requests in the meantime.
        withContext(Dispatchers.IO) {
            dataSource.connection.use { conn ->
                SearchPage(
                    total = countMatches(conn, query),
                    hits = findHits(conn, query, limit, offset),
                )
            }
        }

    private fun countMatches(conn: java.sql.Connection, query: String): Long =
        conn.prepareStatement(COUNT_SQL).use { stmt ->
            stmt.setString(1, query)
            stmt.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else 0L }
        }

    private fun findHits(conn: java.sql.Connection, query: String, limit: Int, offset: Int): List<SearchHit> =
        conn.prepareStatement(SEARCH_SQL).use { stmt ->
            // Values are bound to the `?` placeholders, never concatenated into the SQL string,
            // so user input cannot change the query (no SQL injection).
            stmt.setString(1, query)
            stmt.setInt(2, limit)
            stmt.setInt(3, offset)
            stmt.executeQuery().use { rs ->
                buildList {
                    while (rs.next()) {
                        add(
                            SearchHit(
                                url = rs.getString("url"),
                                title = rs.getString("title"),
                                snippet = rs.getString("snippet"),
                                rank = rs.getDouble("rank"),
                            )
                        )
                    }
                }
            }
        }

    private companion object {
        // plainto_tsquery turns free text like "life love" into 'life' & 'love' (stemmed, stop
        // words removed). Unlike to_tsquery it never fails on user punctuation such as "&" or "!".
        const val COUNT_SQL = """
            SELECT count(*)
            FROM pages
            WHERE search_vector @@ plainto_tsquery('english', ?)
        """

        // Two steps on purpose:
        //  1. `hits` finds and ranks matching rows and applies LIMIT/OFFSET (cheap, uses the index).
        //  2. ts_headline (which re-parses the whole page text and is expensive) then runs only for
        //     the handful of rows actually returned, not for every match.
        // `p.id` is a tie-breaker so pages with equal rank keep a stable order across pages of results.
        const val SEARCH_SQL = """
            WITH q AS (SELECT plainto_tsquery('english', ?) AS query),
            hits AS (
                SELECT p.id, p.url, p.title, p.content, ts_rank(p.search_vector, q.query) AS rank
                FROM pages p, q
                WHERE p.search_vector @@ q.query
                ORDER BY rank DESC, p.id
                LIMIT ? OFFSET ?
            )
            SELECT hits.url,
                   hits.title,
                   hits.rank,
                   ts_headline('english', hits.content, q.query,
                               'StartSel=<b>, StopSel=</b>, MaxWords=35, MinWords=15') AS snippet
            FROM hits, q
            ORDER BY hits.rank DESC, hits.id
        """
    }
}
