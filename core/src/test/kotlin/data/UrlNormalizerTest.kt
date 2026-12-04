package org.example.data

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

// Single normaliser shared by link extraction, config seeds and the API
// (merges the old crawler NormalizeUrlTest and api NormalizeSeedUrlTest).
class UrlNormalizerTest {
    private fun url(raw: String) = normalizeUrl(raw)?.url

    @Test fun `lowercases scheme and host but not path`() =
        assertEquals("https://a.com/Page", url("HTTPS://A.COM/Page"))

    @Test fun `drops fragment, keeps query and non-default port`() =
        assertEquals("http://a.com:8080/p?x=1", url("http://a.com:8080/p?x=1#frag"))

    @Test fun `removes default port`() {
        assertEquals("https://a.com/p", url("https://a.com:443/p"))
        assertEquals("http://a.com/p", url("http://a.com:80/p"))
    }

    @Test fun `removes user info`() =
        assertEquals("https://a.com/p", url("https://user:secret@a.com/p"))

    @Test fun `empty path becomes root and whitespace is trimmed`() =
        assertEquals("https://a.com/", url("  https://a.com  "))

    @Test fun `keeps percent-encoding as is`() =
        assertEquals("https://a.com/a%20b", url("https://a.com/a%20b"))

    @Test fun `returns the lower-cased host`() =
        assertEquals("quotes.toscrape.com", normalizeUrl("https://Quotes.ToScrape.com/page/2/")?.host)

    @Test fun `rejects non-http, relative and garbage urls`() {
        assertNull(normalizeUrl("ftp://a.com/file"))
        assertNull(normalizeUrl("mailto:me@a.com"))
        assertNull(normalizeUrl("javascript:void(0)"))
        assertNull(normalizeUrl("/relative/path"))
        assertNull(normalizeUrl("not a url"))
    }
}
