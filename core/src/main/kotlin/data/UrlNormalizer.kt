package org.example.data

import okhttp3.HttpUrl.Companion.toHttpUrlOrNull

// A URL in canonical form and its lower-cased host. Every URL that goes into Redis (seeds, links, legacy
// migration) passes through normalizeUrl, so a page always has the same key and its host always the same frontier.
data class NormalizedUrl(val url: String, val host: String)

// http/https only; lower-case scheme and host; default port, fragment and user-info removed; empty path -> "/".
// OkHttp's parser is lenient with scraped hrefs (spaces, '|', ...) and percent-encodes them instead of failing.
// A tab can never appear in the result, which is why "host\turl" is a safe processing-list payload.
fun normalizeUrl(raw: String): NormalizedUrl? {
    val parsed = raw.trim().toHttpUrlOrNull() ?: return null
    val url = parsed.newBuilder().username("").password("").fragment(null).build()
    return NormalizedUrl(url.toString(), url.host)
}

// robots.txt of the origin (scheme, host, port) the URL belongs to.
fun robotsTxtUrl(url: String): String? = url.toHttpUrlOrNull()?.resolve("/robots.txt")?.toString()
