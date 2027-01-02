package at.rocworks

import at.rocworks.bus.SeenMessages
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class SeenMessagesTest {
    private var now = 0L
    private fun seen(maxSize: Int = 10) = SeenMessages<String>(maxSize, ttlMs = 100) { now }

    @Test
    fun `an id is a duplicate until its ttl has passed`() {
        val seen = seen()
        assertTrue(seen.add("a"))
        now = 60
        assertTrue(seen.add("b"))
        now = 100
        // A duplicate does not extend the time
        assertFalse(seen.add("a"))
        assertTrue("a" in seen)
        now = 101
        assertFalse("a" in seen)
        assertTrue(seen.add("a"))
        assertFalse(seen.add("b"))
        now = 161
        assertTrue(seen.add("b"))
        assertFalse(seen.add("a"))
    }

    @Test
    fun `the oldest id is dropped when the cache is full`() {
        val seen = seen(maxSize = 2)
        listOf("a", "b").forEach { assertTrue(seen.add(it)) }
        assertFalse(seen.add("a"))
        assertTrue(seen.add("c"))
        assertFalse(seen.add("b"))
        assertFalse(seen.add("c"))
        assertTrue(seen.add("a"))
    }
}
