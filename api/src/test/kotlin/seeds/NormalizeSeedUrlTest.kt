package org.example.api.seeds

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class NormalizeSeedUrlTest {
    @Test fun `lowercases scheme and host but not path`() =
        assertEquals("https://a.com/Page", normalizeSeedUrl("HTTPS://A.COM/Page"))

    @Test fun `drops fragment, keeps query and port`() =
        assertEquals("http://a.com:8080/p?x=1", normalizeSeedUrl("http://a.com:8080/p?x=1#frag"))

    @Test fun `adds root path`() =
        assertEquals("https://a.com/", normalizeSeedUrl("  https://a.com  "))

    @Test fun `keeps percent-encoding as is`() =
        assertEquals("https://a.com/a%20b", normalizeSeedUrl("https://a.com/a%20b"))

    @Test fun `rejects non-http and relative urls`() {
        assertNull(normalizeSeedUrl("ftp://a.com/file"))
        assertNull(normalizeSeedUrl("mailto:me@a.com"))
        assertNull(normalizeSeedUrl("/relative/path"))
        assertNull(normalizeSeedUrl("not a url"))
    }
}
