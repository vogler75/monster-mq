package at.rocworks.bus

import io.zenoh.keyexpr.KeyExpr
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import kotlin.random.Random

class ZenohKeyPatternTest {
    @Test
    fun `a pattern matches the same keys as in Zenoh`() {
        val levels = listOf("a", "b", "ab", "aab", "aba", "@", "@a", "@ab", "a@")
        val chunks = listOf("a", "b", "ab", "@a", "*", "**", "a$*", "$*b", "a$*b", "$*a$*", "$*b$*a", "$*ab$*a$*", "@$*", "@a$*", "$*@")
        val random = Random(4)
        var matches = 0
        repeat(100_000) { round ->
            val expression = KeyExpr.autocanonize((0..random.nextInt(5)).joinToString("/") { chunks.random(random) })
            fun someLevels(count: Int) = List(count) { levels.random(random) }.joinToString("/")
            // Random keys rarely match, so every second one is made from the expression
            val key = if (round % 2 == 0) someLevels(1 + random.nextInt(5)) else Regex("""\*\*|\$\*|\*""").replace(expression.toString()) {
                if (it.value == "**") someLevels(1 + random.nextInt(3)) else levels.random(random)
            }
            val expected = expression.intersects(KeyExpr.tryFrom(key))
            if (expected) matches++
            assertEquals("$expression $key", expected, ZenohKeyPattern(expression.toString()).matches(key))
        }
        assertTrue("$matches", matches > 10_000)
    }

    /** Zenoh itself needs minutes to years for these. */
    @Test(timeout = 5_000)
    fun `many wildcards do not take long`() {
        val levels = List(200) { "a" }.joinToString("/")
        assertFalse(ZenohKeyPattern(List(100) { "**/a" }.joinToString("/") + "/b").matches(levels))
        assertTrue(ZenohKeyPattern(List(100) { "**/a" }.joinToString("/")).matches(levels))
        assertFalse(ZenohKeyPattern("$*a".repeat(1_000) + "b").matches("a".repeat(5_000)))
        assertTrue(ZenohKeyPattern("$*a".repeat(1_000)).matches("a".repeat(5_000)))
        // The recursion would need more than the stack for these
        assertTrue(ZenohKeyPattern("**/b").matches(List(30_000) { "a" }.joinToString("/") + "/b"))
        assertTrue(ZenohKeyPattern(List(30_000) { "*" }.joinToString("/")).matches(List(30_000) { "a" }.joinToString("/")))
    }
}
