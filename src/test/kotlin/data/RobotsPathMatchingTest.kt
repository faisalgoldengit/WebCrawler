package org.example.data


import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class RobotsPathMatchingTest {
    private fun policy(vararg rules: RobotsRule)= RobotPolicy(rules.toList(),null,emptyList())

    @Test fun `disallowed prefix is blocked`()=
        assertFalse(policy(RobotsRule("/private",false)).isPathAllowed("/private/page"))

    @Test fun `path without matching rule is allowed`()=
        assertTrue(policy(RobotsRule("/private",false)).isPathAllowed("/public"))

    @Test fun `longer allow beats shorter disallow`()=
        assertTrue(policy(RobotsRule("/a",false), RobotsRule("/a/b",true)).isPathAllowed("/a/b/c"))


    @Test fun `Allow wins a tie`() =
        assertTrue(policy(RobotsRule("/page", false), RobotsRule("/page", true)).isPathAllowed("/page"))

    @Test fun `wildcard matches anything in between`() =
        assertFalse(policy(RobotsRule("/*.pdf", false)).isPathAllowed("/docs/file.pdf"))

    @Test fun `dollar anchors to end of path`() {
        val p = policy(RobotsRule("/*.pdf$", false))
        assertFalse(p.isPathAllowed("/file.pdf"))
        assertTrue(p.isPathAllowed("/file.pdf?download=1"))
    }
}
