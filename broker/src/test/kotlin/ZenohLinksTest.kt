package at.rocworks.bus

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class ZenohLinksTest {
    private var now = 0L
    private val links = ZenohLinks(isClient = false) { now }

    /** Waits until the other nodes had time to subscribe. */
    private fun settle() { now += 2_000 }

    @Test
    fun `the connection is up while there is at least one node`() {
        assertFalse(links.isUp)
        links.add("a", isRouter = false)
        links.add("b", isRouter = false)
        settle()
        links.remove("a")
        assertTrue(links.isUp && links.hasNodes)
        links.remove("b")
        assertFalse(links.isUp || links.hasNodes)
        links.add("a", isRouter = false)
        settle()
        links.clear()
        assertFalse(links.isUp || links.hasNodes)
    }

    @Test
    fun `messages wait a moment for other nodes that come back too`() {
        repeat(2) {
            links.add("a", isRouter = false)
            now += 1_999
            assertFalse(links.isUp)
            // The first node decides, so that many nodes one after the other do not hold up the messages
            links.add("b", isRouter = false)
            now += 1
            assertTrue(links.isUp)
            links.add("c", isRouter = false)
            assertTrue(links.isUp)
            listOf("a", "b", "c").forEach(links::remove)
        }
    }

    @Test
    fun `messages wait for the first node however late it comes`() {
        now = 1_000_000
        assertFalse(links.isUp)
        links.add("a", isRouter = false)
        assertFalse(links.isUp)
        settle()
        assertTrue(links.isUp)
    }

    @Test
    fun `nodes share a connection if there are more of them or a router`() {
        links.add("a", isRouter = false)
        assertFalse(links.isShared)
        links.add("b", isRouter = false)
        assertTrue(links.isShared)
        links.remove("a")
        assertFalse(links.isShared)
        links.add("c", isRouter = true)
        links.remove("b")
        assertTrue(links.isShared)
        // A client always has a router or peer that can have other links
        assertTrue(ZenohLinks(isClient = true).isShared)
    }

    @Test
    fun `a connection is down after Zenoh has given up all links`() {
        links.add("a", isRouter = false)
        links.add("b", isRouter = false)
        now = 10_000
        links.onTimeout(1, durationMs = 5_000)
        assertTrue(links.isUp)
        links.onTimeout(2, durationMs = 9_999)
        assertFalse(links.isUp)
        links.remove("a")
        links.remove("b")
        links.add("a", isRouter = false)
        settle()
        assertTrue(links.isUp)
    }

    @Test
    fun `the node that is left is not the one that Zenoh gave up`() {
        links.add("slow", isRouter = false)
        links.add("healthy", isRouter = false)
        now = 10_000
        links.remove("slow")
        now = 10_001
        links.onTimeout(1, durationMs = 5_000)
        assertTrue(links.isUp)
    }

    @Test
    fun `a wrong assumption about a link does not last`() {
        links.add("a", isRouter = false)
        now = 10_000
        links.onTimeout(1, durationMs = 5_000)
        now = 29_999
        assertEquals(false to true, links.isUp to links.hasNodes)
        now = 30_000
        assertTrue(links.isUp)
    }
}
