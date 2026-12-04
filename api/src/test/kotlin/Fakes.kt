package org.example.api

import org.example.api.search.SearchPage
import org.example.api.search.SearchRepository
import org.example.api.seeds.SeedQueue
import org.example.api.stats.StatsRepository

// In-memory stand-ins for Postgres/Redis. They implement the same interfaces as the real
// repositories, so apiModule() can't tell the difference, and they record how they were called
// so tests can assert on it.

/** Matches any page whose title contains the query (case-insensitive). */
class FakeSearchRepository(
    private val pages: List<SearchHit> = emptyList(),
    private val failWith: Exception? = null,   // set to simulate the database being down
) : SearchRepository {
    data class Call(val query: String, val limit: Int, val offset: Int)
    val calls = mutableListOf<Call>()

    override suspend fun search(query: String, limit: Int, offset: Int): SearchPage {
        calls += Call(query, limit, offset)
        failWith?.let { throw it }
        val matches = pages.filter { it.title.contains(query, ignoreCase = true) }
        return SearchPage(total = matches.size.toLong(), hits = matches.drop(offset).take(limit))
    }
}

class FakeStatsRepository(private val stats: StatsResponse = StatsResponse(0, 0, 0)) : StatsRepository {
    override suspend fun stats() = stats
}

/** Behaves like RedisSeedQueue: a URL seen before goes to alreadySeen instead of its frontier. */
class FakeSeedQueue(alreadyVisited: Set<String> = emptySet()) : SeedQueue {
    private val visited = alreadyVisited.toMutableSet()
    val queued = mutableListOf<String>()

    override suspend fun enqueue(urls: List<String>): SeedResponse {
        val (fresh, seen) = urls.distinct().partition { visited.add(it) }
        queued += fresh
        return SeedResponse(accepted = fresh, alreadySeen = seen)
    }
}
