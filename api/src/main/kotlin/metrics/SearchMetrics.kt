package org.example.api.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.example.api.search.SearchPage
import org.example.api.search.SearchRepository
import org.example.metrics.timeBlock

// Rules for every meter here:
//   - Tags only from small fixed sets (terms = 1, 2, 3plus). Never the query text.
//   - Lowercase dot-separated names in base units (exported as _seconds, _total).
//   - Every meter has a description and is registered in this constructor, so /metrics lists it at zero.
class SearchMetrics(registry: MeterRegistry){
    enum class Terms(val tag:String) {
        ONE("1"),
        TWO("2"),
        MANY("3plus")
    }

    // count(*) and the ranked page are timed separately: on common words count(*) can dominate.
    @PublishedApi
    internal val countTimer: Map<Terms, Timer> = Terms.entries.associateWith { terms ->
        Timer.builder("search.db.count")
            .description("Time of the count(*) query that gives a search its total")
            .tag("terms", terms.tag)
            .register(registry)
    }

    @PublishedApi
    internal val hitsTimer: Map<Terms, Timer> = Terms.entries.associateWith { terms ->
        Timer.builder("search.db.hits")
            .description("Time of the query that ranks one page of hits and builds their snippets")
            .tag("terms", terms.tag)
            .register(registry)
    }

    private val matches: DistributionSummary = DistributionSummary.builder("search.matches")
        .description("Rows matched by a search before LIMIT")
        .publishPercentileHistogram()
        .register(registry)

    private val empty: Counter = Counter.builder("search.results.empty")
        .description("Searches that matched nothing")
        .register(registry)

    inline fun <T> timeCount(query: String, block: () -> T): T = countTimer.getValue(termsOf(query)).timeBlock(block)
    inline fun <T> timeHits(query: String, block: () -> T): T = hitsTimer.getValue(termsOf(query)).timeBlock(block)

    fun recordMatches(count: Long) {
        matches.record(count.toDouble())
        if (count == 0L) empty.increment()
    }

    @PublishedApi
    internal fun termsOf(query:String):Terms=
        when(query.trim().split(Regex("\\s+")).size){
            1-> Terms.ONE
            2-> Terms.TWO
            else -> Terms.MANY
        }
}

// Records what every search matched; the two DB timings are taken inside PostgresSearchRepository.
class MeasuredSearchRepository(
    private val inner: SearchRepository,
    private val metrics: SearchMetrics,
) : SearchRepository {
    override suspend fun search(query: String, limit: Int, offset: Int): SearchPage {
        val page = inner.search(query, limit, offset)
        metrics.recordMatches(page.total)
        return page
    }
}
