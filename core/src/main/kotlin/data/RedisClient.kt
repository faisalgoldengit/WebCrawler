package org.example.data

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import redis.clients.jedis.JedisPool
import redis.clients.jedis.JedisPoolConfig
import org.example.data.RobotPolicy
import org.example.data.RobotTXTparser
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlin.math.exp

// Redis key names shared by the crawler and the API. They must match the literals used in
// the crawler's Main.kt ("crawler:queue" / "visited:urls"), otherwise the API would push
// seeds into a queue nobody reads.
object RedisKeys {
    const val QUEUE = "crawler:queue"
    const val VISITED = "visited:urls"
}

// host/port default to localhost:6379 so the crawler's `RedisClient()` call behaves as before;
// the API passes the values it read from REDIS_HOST / REDIS_PORT.
class RedisClient(host: String = "localhost", port: Int = 6379){
    private val pool = JedisPool(
        JedisPoolConfig().apply {
            maxTotal = 32       // enough headroom for N workers doing brpop + concurrent ops
            maxIdle = 16
            minIdle = 4
            testOnBorrow = true
        },
        host, port
    )

    suspend fun pushUrl(queueKey:String,url: String)=withContext(Dispatchers.IO){

        pool.resource.use{jedis->
            jedis.lpush(queueKey,url)

        }
    }

    suspend fun popUrlBlocking(queueKey:String,timeout:Int=0):String?=withContext(Dispatchers.IO){
            pool.resource.use{jedis->
                jedis.brpop(timeout.toDouble(),queueKey)?.value
            }

    }

    suspend fun markVisitedIfNew(url:String):Boolean=withContext(Dispatchers.IO) {
        pool.resource.use { jedis ->
            jedis.sadd("visited:urls",url)==1L

        }
    }
    suspend fun VisitedSize():Long=withContext(Dispatchers.IO){

        pool.resource.use {jedis->
            jedis.scard("visited:urls")

        }
    }

    // Number of URLs currently waiting in the crawl queue (LLEN).
    suspend fun queueSize(queueKey: String): Long = withContext(Dispatchers.IO) {
        pool.resource.use { jedis -> jedis.llen(queueKey) }
    }

    suspend fun cacheRobotsTxt(domain:String, policy: RobotPolicy?, ttl:Long=86400)=withContext(Dispatchers.IO){

        val content = Json.encodeToString(policy)
        pool.resource.use { jedis ->
            jedis.setex("robots:$domain",ttl,content)
        }
    }

    suspend fun getCachedRobotsTxt(domain:String): RobotPolicy?=withContext(Dispatchers.IO){
        pool.resource.use{jedis ->
            // Cache miss -> jedis returns null; return null so the caller fetches robots.txt.
            // (A cached "null" string, stored after a failed fetch, still decodes to null.)
            jedis.get("robots:$domain")?.let { Json.decodeFromString<RobotPolicy?>(it) }
        }

    }

    suspend fun isDomainAvailable(domain:String,delayMs: Long): Boolean=withContext(Dispatchers.IO){
        if(delayMs<=0){
            return@withContext true
        }
        pool.resource.use { jedis ->
            val key = "ratelimit:$domain"
            val now = System.currentTimeMillis()

            val expire = now+delayMs
            val result = jedis.set(key, expire.toString(),redis.clients.jedis.params.SetParams().nx().px(delayMs))

            result!=null
        }
    }

    fun delete(key:String){
        pool.resource.use{jedis->
            jedis.del(key)
        }
    }
    fun queueLength(queueKey: String):Long =
        pool.resource.use{jedis->
            jedis.llen(queueKey)
        }

    fun close() = pool.close()



}