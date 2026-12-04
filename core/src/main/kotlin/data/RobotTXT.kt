package org.example.data

import kotlinx.serialization.Serializable
@Serializable
data class RobotsRule(val path:String,val allow:Boolean)

@Serializable
data class RobotPolicy(
    val rules:List<RobotsRule>,
    val crawlDelayMs:Long?,
    val sitemaps:List<String>
){
    fun isPathAllowed(path: String): Boolean {
        // Convert robots.txt pattern to regex: * = wildcard, $ = end anchor
        fun toRegex(pattern: String): Regex {
            val hasEndAnchor = pattern.endsWith("$")
            val basepattern = if(hasEndAnchor) pattern.removeSuffix("$") else pattern
            val escaped = basepattern
                .split("*")
                .joinToString(".*") {
                    if(it.isEmpty()) "" else Regex.escape(it)
                }
            val suffix = if(hasEndAnchor) "$" else ""
            return Regex("^$escaped$suffix")
        }


        val matches = rules.filter { toRegex(it.path).containsMatchIn(path) }
        if (matches.isEmpty()) return true // no matching rule = allowed by default

        // Longest path match wins (per spec); Allow wins ties over Disallow
        val best = matches.maxWith(compareBy({it.path.length},{it.allow}))
        return best.allow
    }
}


class RobotTXTparser{
    fun parse(content:String,userAgent:String): RobotPolicy{
        val lines = content.lines().map { it.trim() }
        val blocks = mutableListOf<Triple<List<String>, MutableList<RobotsRule>,Long?>>()
        var currentAgents = mutableListOf<String>()
        var currentRules = mutableListOf<RobotsRule>()
        var crawlDelay: Long? = null
        val sitemaps = mutableListOf<String>()

        fun flush(){
            if(currentAgents.isNotEmpty()){blocks.add(Triple(currentAgents,currentRules,crawlDelay))}
            currentAgents = mutableListOf()
            currentRules = mutableListOf()
            crawlDelay = null
        }

        for(raw in lines) {
            val line = raw.substringBefore("#").trim()
            if (line.isEmpty()) continue

            val (key, value) = line.split(":", limit = 2).map { it.trim() }
                .let { if (it.size == 2) it[0] to it[1] else return@let null } ?: continue
            when (key.lowercase()) {
                "user-agent" -> {
                    // A new User-agent after rules started a new block
                    if (currentRules.isNotEmpty()) flush()
                    currentAgents.add(value.lowercase())
                }

                "disallow" -> if (value.isNotEmpty()) currentRules.add(RobotsRule(value, allow = false))
                else currentRules.add(RobotsRule("", allow = true)) // empty Disallow = allow all
                "allow" -> currentRules.add(RobotsRule(value, allow = true))
                "crawl-delay" -> crawlDelay = value.toDoubleOrNull()?.let { (it * 1000).toLong() }
                "sitemap" -> sitemaps.add(value)
            }
        }
        flush()
        // Groups are matched on the product token ("FaisalCrawler" in "FaisalCrawler/1.0 (+https://...)").
        val token = userAgent.substringBefore('/').trim().lowercase()
        val exact = blocks.firstOrNull { it.first.contains(token) }
        val wildcard = blocks.firstOrNull { it.first.contains("*") }
        val chosen = exact ?: wildcard

        return RobotPolicy(
            rules = chosen?.second?:emptyList(),
            crawlDelayMs = chosen?.third,       // null = no Crawl-delay: the crawler applies its own minimum
            sitemaps=sitemaps
        )

    }


}