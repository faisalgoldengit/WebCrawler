package org.example.data.repository

import kotlinx.coroutines.test.runTest
import org.example.data.db.DatabaseFactory
import org.jetbrains.exposed.sql.transactions.transaction
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals

@Testcontainers
class PageRepositoryTest {

    companion object {
        @Container @JvmStatic
        val postgres = PostgreSQLContainer("postgres:16-alpine")

        @BeforeAll @JvmStatic                  // ONCE for the whole class, after the container starts
        fun connect() {
            DatabaseFactory.init(postgres.jdbcUrl, postgres.username, postgres.password)
        }
    }

    @BeforeTest                                // before EVERY test: start from an empty table
    fun cleanTable() {
        transaction(DatabaseFactory.db) { exec("TRUNCATE pages RESTART IDENTITY") }
    }

    @Test
    fun `search ranks title matches first`() = runTest {
        PageRepository.save("https://a.com/1", "Albert Einstein", "physicist")
        PageRepository.save("https://a.com/2", "Quotes", "a quote by Albert Einstein")

        assertEquals(listOf("https://a.com/1", "https://a.com/2"), PageRepository.search("Einstein"))
    }

    @Test
    fun `saving the same url twice updates instead of duplicating`() = runTest {
        PageRepository.save("https://a.com/1", "Old title", "old")
        PageRepository.save("https://a.com/1", "New title", "fresh content")

        assertEquals(listOf("https://a.com/1"), PageRepository.search("fresh"))
        assertEquals(emptyList(), PageRepository.search("old"))
    }
}