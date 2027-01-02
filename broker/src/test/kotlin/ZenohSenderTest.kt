package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import io.vertx.core.json.JsonObject
import io.zenoh.qos.CongestionControl
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.logging.Logger

class ZenohSenderTest {
    private val link = CountDownLatch(1)
    private val sending = CountDownLatch(1)
    private val sent = CopyOnWriteArrayList<String>()
    private lateinit var sender: ZenohSender

    private fun start(limits: JsonObject) {
        sender = ZenohSender(ZenohSender.Limits(limits), Logger.getAnonymousLogger()) { item, _ ->
            sending.countDown()
            link.await()
            sent.add(item.key)
        }
        sender.start()
        // Occupies the thread, so that everything after it waits in the queue
        offer("first")
        assertTrue(sending.await(5, TimeUnit.SECONDS))
    }

    private fun offer(key: String, qos: Int = 1, size: Int = 1) = sender.offer(ZenohSender.Item(key, BrokerMessage(
        topicName = key, payload = ByteArray(size), qosLevel = qos, isRetain = false, clientId = "test"
    )) {})

    @After
    fun tearDown() {
        link.countDown()
        if (::sender.isInitialized) sender.close()
    }

    @Test
    fun `messages wait in order and the ones above the limit are dropped`() {
        start(JsonObject().put("MaxQueued", 4))
        assertTrue(offer("a", qos = 1))
        assertTrue(offer("b", qos = 0))
        // Only QoS 1 and 2 may use the second half of the queue
        assertFalse(offer("c", qos = 0))
        assertTrue(offer("d", qos = 2))
        assertTrue(offer("e", qos = 1))
        assertFalse(offer("f", qos = 2))
        assertEquals(2, sender.droppedCount)

        link.countDown()
        sender.close()
        assertEquals(listOf("first", "a", "b", "d", "e"), sent)
        assertFalse(offer("late"))
    }

    @Test
    fun `the size of the waiting messages is limited`() {
        start(JsonObject().put("MaxQueuedMb", 1))
        // A single message may be larger than the limit
        assertTrue(offer("large", size = 2_000_000))
        assertFalse(offer("small"))
        link.countDown()
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (sent.size < 2 && System.nanoTime() < deadline) Thread.sleep(5)
        assertTrue(offer("next"))
    }

    @Test
    fun `the congestion control follows the QoS unless it is set`() {
        fun controls(name: String?) = ZenohSender.Limits(JsonObject().apply { if (name != null) put("CongestionControl", name) })
            .let { limits -> (0..2).map { limits.congestionControl(it) } }
        val (drop, block) = CongestionControl.DROP to CongestionControl.BLOCK
        assertEquals(listOf(drop, block, block), controls(null))
        assertEquals(listOf(drop, drop, drop), controls("drop"))
        assertEquals(listOf(block, block, block), controls("BLOCK"))
    }

    @Test
    fun `invalid settings are rejected`() {
        mapOf("CongestionControl" to "other", "MaxQueued" to 0, "MaxQueuedMb" to 0).forEach { (name, value) ->
            val error = assertThrows(IllegalArgumentException::class.java) { ZenohSender.Limits(JsonObject().put(name, value)) }
            assertTrue(error.message, error.message!!.contains("Zenoh.Publish.$name"))
        }
    }
}
