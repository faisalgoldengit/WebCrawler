package org.example.api.seeds

import kotlinx.coroutines.test.runTest
import org.example.api.SeedResponse
import org.example.data.RedisClient
import org.example.data.RedisKeys
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.testcontainers.containers.GenericContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import redis.clients.jedis.JedisPooled
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@Testcontainers
class RedisSeedQueueTest {

    companion object {
        @Container @JvmStatic
        val container = GenericContainer<Nothing>("redis:7-alpine").apply { withExposedPorts(6379) }

        lateinit var redis: RedisClient
        lateinit var raw: JedisPooled

        @BeforeAll @JvmStatic
        fun connect() {
            redis = RedisClient(container.host, container.getMappedPort(6379))
            raw = JedisPooled(container.host, container.getMappedPort(6379))
        }

        @AfterAll @JvmStatic
        fun close() {
            redis.close()
            raw.close()
        }
    }

    @BeforeTest
    fun flush() { raw.flushAll() }

    @Test
    fun `seeds widen the crawl scope and land in their host frontiers`() = runTest {
        val response = RedisSeedQueue(redis).enqueue(listOf("https://a.test/", "https://b.test/x", "https://a.test/"))

        assertEquals(SeedResponse(accepted = listOf("https://a.test/", "https://b.test/x"), alreadySeen = emptyList()), response)
        assertEquals(setOf("a.test", "b.test"), raw.smembers(RedisKeys.ALLOWED_HOSTS))
        assertEquals(listOf("https://a.test/"), raw.lrange(RedisKeys.frontier("a.test"), 0, -1))
        assertEquals(listOf("https://b.test/x"), raw.lrange(RedisKeys.frontier("b.test"), 0, -1))
        assertTrue(raw.zscore(RedisKeys.DOMAINS_READY, "a.test") != null)
    }

    @Test
    fun `already visited seeds are reported and not queued again`() = runTest {
        RedisSeedQueue(redis).enqueue(listOf("https://a.test/"))

        val response = RedisSeedQueue(redis).enqueue(listOf("https://a.test/", "https://a.test/new"))

        assertEquals(SeedResponse(accepted = listOf("https://a.test/new"), alreadySeen = listOf("https://a.test/")), response)
        assertEquals(2, raw.llen(RedisKeys.frontier("a.test")))
    }
}
