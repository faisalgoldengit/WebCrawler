package org.example.data.db

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.Dispatchers
import org.flywaydb.core.Flyway
import org.jetbrains.exposed.sql.Database
import org.jetbrains.exposed.sql.transactions.experimental.newSuspendedTransaction

object DatabaseFactory {
    lateinit var db: Database
        private set
    private lateinit var ds: HikariDataSource

    // The shared HikariCP pool. Exposed uses it through `db`; code that wants plain JDBC
    // (e.g. the API's full-text search) borrows connections from the same pool via this.
    val dataSource: HikariDataSource
        get() = ds

    // poolName becomes the `pool` tag of the hikaricp.connections.* meters ("crawler-db", "api-db").
    fun init(
        jdbcUrl: String, user: String, password: String, maxPool: Int = 20,
        poolName: String = "db", registry: MeterRegistry? = null,
    ) {
        ds = HikariDataSource(hikariConfig(jdbcUrl, user, password, maxPool, poolName, registry))

        // Run pending migrations before anyone else touches the DB.
        Flyway.configure().dataSource(ds).load().migrate()

        db = Database.connect(ds)
    }

    // Separate from init so a test can check the pool's meters without a database.
    fun hikariConfig(
        jdbcUrl: String, user: String, password: String, maxPool: Int,
        poolName: String, registry: MeterRegistry?,
    ) = HikariConfig().apply {
        this.jdbcUrl = jdbcUrl
        this.username = user
        this.password = password
        this.driverClassName = "org.postgresql.Driver"
        this.maximumPoolSize = maxPool
        this.isAutoCommit = false
        this.poolName = poolName
        registry?.let { metricsTrackerFactory = MicrometerMetricsTrackerFactory(it) }
    }

    fun close(){
        if(::db.isInitialized && !ds.isClosed){
            ds.close()
        }
    }

    // Wrap suspend functions with this. It runs the block in a real DB transaction
    // on the IO dispatcher, so it doesn't block the coroutine's event thread.
    suspend fun <T> dbQuery(block: suspend () -> T): T =
        newSuspendedTransaction(Dispatchers.IO, db) { block() }
}