package org.example


import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class NormalizeUrlTest {
    @Test
    fun `strips fragment`() =
        assertEquals("https://a.com/page", normalizeUrl("https://a.com/page#top"))

    @Test fun `lowercases host`() =
        assertEquals("https://a.com/Page", normalizeUrl("https://A.COM/Page"))   // path case matters, host doesn't

    @Test fun `rejects non-http schemes`() {
        assertNull(normalizeUrl("mailto:me@a.com"))
        assertNull(normalizeUrl("javascript:void(0)"))
    }

    @Test fun `trims whitespace`() =
        assertEquals("https://a.com/", normalizeUrl("  https://a.com/  "))
}