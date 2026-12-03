package org.example.api.metrics

import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.example.api.search.SearchPage
import org.example.api.search.SearchRepository
import org.example.metrics.timeBlock

class SearchMetrics(private val registry: MeterRegistry){
    enum class Terms(val tag:String) {
        ONE("1"),
        TWO("2"),
        MANY("3plus")
    }

    @PublishedApi
    internal val queryTimer:Map<Terms,Timer> =Terms.entries.associateWith { terms->
        Timer.builder("search.db.query")
            .description("Time spent in Postgres full text search query")
            .tag("terms",terms.tag)
            .register(registry)

    }
    private val matches: DistributionSummary = DistributionSummary.builder("search.matches")
        .description("Rows matched by a search before LIMIT")
        .publishPercentileHistogram()
        .register(registry)

    inline fun <T> timeQuery(query:String,block: () -> T):T=
        queryTimer.getValue(termsOf(query)).timeBlock(block)


    fun recordMatches(count:Int)=matches.record(count.toDouble())

    @PublishedApi
    internal fun termsOf(query:String):Terms=
        when(query.trim().split(Regex("\\s+")).size){
            1-> Terms.ONE
            2-> Terms.TWO
            else -> Terms.MANY
        }
}

// In SearchMetrics.kt, replacing the SearchService class
class TimedSearchRepository(
    private val inner: SearchRepository,
    private val metrics: SearchMetrics,
) : SearchRepository {
    override suspend fun search(query: String, limit: Int, offset: Int): SearchPage {
        val page = metrics.timeQuery(query) { inner.search(query, limit, offset) }
        metrics.recordMatches(page.total.toInt())
        return page
    }
}