package org.example.data

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class RobotTxtParserTest {
    private val parser = RobotTXTparser()

    @Test
    fun `picks the group matching our user agent over wildcard`(){
        val txt = """
            User-agent:*
            Disallow: /
            
            User-agent: MyCrawlerBot
            Disallow: /private
          """.trimIndent()
        val policy = parser.parse(txt,"MyCrawlerBot")

        assertEquals(listOf(RobotsRule("/private", allow = false)),policy.rules)
    }

    @Test
    fun `falls back to wildcard when agent not listed`(){
        val txt = """
            User-agent:*
            Disallow: /admin
            
            User-agent: GoogleBot
            Disallow: /private
          """.trimIndent()
        val policy = parser.parse(txt,"MyCrawlerBot")

        assertEquals(listOf(RobotsRule("/admin", allow = false)),policy.rules)
    }

    @Test
    fun `crawl delay is taken from the agent listed`(){
        val txt = """
            User-agent:*
            Disallow: /private
            Crawl-delay: 1
            
            User-agent: SlowBot
            Disallow: /private
            Crawl-delay: 30
          """.trimIndent()
        val policy = parser.parse(txt,"MyCrawlerBot")

        assertEquals(1000L,policy.crawlDelayMs)
    }

    @Test
    fun `empty robot txt means no rules`(){
        val policy = parser.parse("","MyCrawlerBot")
        assertTrue(policy.rules.isEmpty())
    }

    @Test
    fun `comments and blank lines ignored`(){
        val txt = """
            User-agent:*
            
            
            Disallow: /tmp
          """.trimIndent()
        val policy = parser.parse(txt,"MyCrawlerBot")

        assertEquals(listOf(RobotsRule("/tmp", allow = false)),policy.rules)
    }

    @Test
    fun `sitemaps are collected regardless of bot name`(){
        val txt = """
            Sitemap:https://example.com/sitemaps.xml
            User-agent:GoogleBot
            Disallow: /private
            
          """.trimIndent()
        val policy = parser.parse(txt,"MyCrawlerBot")

        assertEquals(listOf("https://example.com/sitemaps.xml"),policy.sitemaps)
    }

    @Test
    fun `our group is matched case-insensitively`(){
        val txt = """
            User-agent: faisalcrawler
            Disallow: /mine
          """.trimIndent()
        val policy = parser.parse(txt,"FaisalCrawler")

        assertEquals(listOf(RobotsRule("/mine", allow = false)),policy.rules)
    }

    @Test
    fun `our group wins over wildcard even when wildcard comes first`(){
        val txt = """
            User-agent: *
            Disallow: /
            Crawl-delay: 1

            User-agent: FAISALCRAWLER
            Disallow: /mine
            Crawl-delay: 5
          """.trimIndent()
        val policy = parser.parse(txt,"FaisalCrawler")

        assertEquals(listOf(RobotsRule("/mine", allow = false)),policy.rules)
        assertEquals(5000L,policy.crawlDelayMs)
    }

    @Test
    fun `wildcard group applies when no group names us`(){
        val txt = """
            User-agent: OtherBot
            Disallow: /mine

            User-agent: *
            Disallow: /all
          """.trimIndent()
        val policy = parser.parse(txt,"FaisalCrawler")

        assertEquals(listOf(RobotsRule("/all", allow = false)),policy.rules)
    }

    @Test
    fun `full user agent string is matched on its product token`(){
        val txt = """
            User-agent: FaisalCrawler
            Disallow: /mine

            User-agent: *
            Disallow: /all
          """.trimIndent()
        val policy = parser.parse(txt,"FaisalCrawler/1.0 (+https://github.com/faisalgoldengit/WebCrawler#about-the-crawler)")

        assertEquals(listOf(RobotsRule("/mine", allow = false)),policy.rules)
    }

}