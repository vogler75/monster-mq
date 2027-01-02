package at.rocworks

import at.rocworks.bus.MessageCopies
import at.rocworks.data.BrokerMessage
import at.rocworks.data.MessageOrigin
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

class MessageCopiesTest {
    private var now = 0L
    private val applied = mutableListOf<BrokerMessage>()
    private fun copies(maxSize: Int = 1_000) = MessageCopies("self", maxSize, ttlMs = 100) { now }

    private fun message(number: Long?, topic: String = "t", source: String = "a") = BrokerMessage(
        topicName = topic, payload = "$number".toByteArray(), qosLevel = 1, isRetain = true, clientId = "c",
        origin = number?.let { MessageOrigin(source, it) }
    )

    private fun MessageCopies.receive(vararg numbers: Long, topic: String = "t", source: String = "a") =
        numbers.forEach { applyOnce(message(it, topic, source), applied::add) }

    private fun numbers() = applied.map { String(it.payload) }.also { applied.clear() }

    @Test
    fun `a message is applied once`() {
        val copies = copies()
        copies.receive(1, 1, 2, 1, 2)
        // The same number for another topic or from another source is another message
        copies.receive(1, topic = "u")
        copies.receive(1, source = "b")
        assertEquals(listOf("1", "2", "1", "1"), numbers())
        // Without an origin nothing tells that it is a copy
        repeat(2) { assertTrue(copies.applyOnce(message(null), applied::add)) }
        assertEquals(listOf("null", "null"), numbers())
    }

    @Test
    fun `the newest message is the last one after an outage`() {
        val copies = copies()
        // One link has lost 2 and 3, the other one delivers everything later
        copies.receive(1, 4)
        copies.receive(1, 2, 3, 4)
        assertEquals(listOf("1", "4", "2", "3", "4"), applied.map { String(it.payload) })
        // The queues of clients store a message by its id
        assertNotEquals(applied[1].messageUuid, applied[4].messageUuid)
        applied.clear()
        copies.receive(1, 2, 3, 4)
        assertEquals(emptyList<String>(), numbers())
    }

    @Test
    fun `the newest message is also the last one after an outage that is longer than the ttl`() {
        val copies = copies()
        copies.receive(1, 2, 3)
        now = 101
        copies.receive(3)
        assertEquals(listOf("1", "2", "3"), numbers())
        copies.receive(1, 2, 3)
        assertEquals("3", numbers().last())
    }

    @Test
    fun `an old message of one source also replaces the value of another one`() {
        val copies = copies()
        copies.receive(2)
        copies.receive(1, source = "b")
        copies.receive(1)
        assertEquals(listOf("2", "1", "1"), numbers())
        copies.receive(1, source = "b")
        assertEquals(listOf("1"), numbers())
    }

    @Test
    fun `a newer message follows on a retained snapshot`() {
        val copies = copies()
        // The snapshot was read before 2 was published, which was faster on the other link
        copies.receive(2)
        copies.applySnapshot(message(null), applied::add)
        copies.receive(2, 2)
        assertEquals(listOf("2", "null", "2"), numbers())
    }

    @Test
    fun `a message that could not be applied is not known`() {
        val copies = copies()
        runCatching { copies.applyOnce(message(1)) { error("broken") } }
        copies.receive(1)
        assertEquals(listOf("1"), numbers())
    }

    @Test
    fun `copies on two links do not change the order`() {
        val copies = copies()
        val (isApplying, isOtherLinkReady) = CountDownLatch(1) to CountDownLatch(1)
        val slowLink = thread {
            copies.applyOnce(message(1)) {
                isApplying.countDown()
                // Without the lock the other link applies 2 now
                isOtherLinkReady.await(5, TimeUnit.SECONDS)
                Thread.sleep(200)
                applied.add(it)
            }
        }
        assertTrue(isApplying.await(5, TimeUnit.SECONDS))
        isOtherLinkReady.countDown()
        copies.receive(1, 2)
        slowLink.join()
        assertEquals(listOf("1", "2"), numbers())
    }

    @Test
    fun `applying a message takes the same time with a full cache`() {
        val copies = copies(maxSize = 100_000)
        fun receive(numbers: LongRange) = numbers.count { copies.applyOnce(message(it, "t$it")) {} }
        receive(1L..100_000L)

        val start = System.nanoTime()
        assertEquals(20_000, receive(100_001L..120_000L))
        val ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)

        // Milliseconds are normal; a scan of the cache for every message needs several seconds
        assertTrue("20,000 messages took $ms ms", ms < 1_000)
        assertEquals(0, receive(100_001L..100_001L))
    }

    @Test
    fun `the numbers of a broker increase across restarts`() {
        val first = MessageCopies.newOrigin("a")
        assertTrue(MessageCopies.newOrigin("a").number > first.number)
        // The next run starts with a later time
        assertTrue(first.number < (System.currentTimeMillis() + 1) * 1_000_000)
        assertTrue(first.number > (System.currentTimeMillis() - TimeUnit.DAYS.toMillis(1)) * 1_000_000)
    }

    @Test
    fun `only the source with a node id names a PeerLink broker`() {
        assertEquals("a", MessageOrigin("a", 1).nodeId)
        assertEquals("a", MessageOrigin("a/1f", 1).nodeId)
        assertNull(MessageOrigin("/zenoh/a", 1).nodeId)
    }
}
