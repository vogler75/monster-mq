package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import io.vertx.core.json.JsonObject
import io.zenoh.qos.CongestionControl
import io.zenoh.qos.Priority
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger

class ZenohSenderTest {
    private class TestLink : ZenohSender.Link {
        @Volatile override var isUp = true
        @Volatile override var hasNodes = false
        @Volatile override var isShared = false
        override fun onTimeout(links: Int, durationMs: Long) { isUp = false }
    }

    private val link = TestLink()
    private val congestion = CountDownLatch(1)
    private val sending = CountDownLatch(1)
    private val sent = CopyOnWriteArrayList<String>()
    private val reported = AtomicInteger()
    private val warnings = CopyOnWriteArrayList<String>()
    private val logger = Logger.getAnonymousLogger().apply {
        useParentHandlers = false
        addHandler(object : Handler() {
            override fun publish(record: LogRecord) { warnings.add(record.message) }
            override fun flush() {}
            override fun close() {}
        })
    }
    private lateinit var sender: ZenohSender

    private fun start(limits: JsonObject) {
        sender = ZenohSender(ZenohSender.Limits(limits), logger, link, maxBlockMs = 60_000) { item, _, _ ->
            sending.countDown()
            congestion.await()
            sent.add(item.key)
        }
        sender.start()
        // Occupies the thread, so that everything after it waits in the queue
        offer("first")
        assertTrue(sending.await(5, TimeUnit.SECONDS))
    }

    /** @param send what Zenoh does with a message, in addition to taking it */
    private fun startWith(maxBlockMs: Long = 60_000, maxQueued: Int = 100_000, send: (String, CongestionControl) -> Unit = { _, _ -> }) =
        startWithPriority(maxBlockMs, maxQueued) { key, control, _ -> send(key, control) }

    private fun startWithPriority(maxBlockMs: Long = 60_000, maxQueued: Int = 100_000, send: (String, CongestionControl, Priority) -> Unit) {
        sender = ZenohSender(ZenohSender.Limits(JsonObject().put("MaxQueued", maxQueued)), logger, link, maxBlockMs) { item, control, priority ->
            sent.add(item.key)
            send(item.key, control, priority)
            true
        }
        sender.start()
    }

    private fun offer(key: String, qos: Int = 1, size: Int = 1, ageSeconds: Long = 0) = sender.offer(ZenohSender.Item(key, BrokerMessage(
        topicName = key, payload = ByteArray(size), qosLevel = qos, isRetain = false, clientId = "test"
    ), System.nanoTime() - TimeUnit.SECONDS.toNanos(ageSeconds)) { reported.incrementAndGet() })

    private fun await(text: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (!condition()) {
            assertTrue("Timeout: $text", System.nanoTime() < deadline)
            Thread.sleep(5)
        }
    }

    @After
    fun tearDown() {
        congestion.countDown()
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

        congestion.countDown()
        sender.close()
        assertEquals(listOf("first", "a", "b", "d", "e"), sent)
        assertFalse(offer("late"))
    }

    @Test
    fun `the sender is congested when a quarter of the queue is used`() {
        start(JsonObject().put("MaxQueued", 8))
        assertEquals(listOf(false, false, true), List(3) { offer("$it"); sender.isCongested })
        sender.close()
        start(JsonObject().put("MaxQueuedMb", 1))
        assertEquals(listOf(false, false, true), List(3) { offer("$it", size = 100_000); sender.isCongested })
    }

    @Test
    fun `the size of the waiting messages is limited`() {
        start(JsonObject().put("MaxQueuedMb", 1))
        // A single message may be larger than the limit
        assertTrue(offer("large", size = 2_000_000))
        assertFalse(offer("small"))
        congestion.countDown()
        await("messages") { sent.size == 2 }
        assertTrue(offer("next"))
    }

    @Test
    fun `messages wait for a connection`() {
        link.isUp = false
        startWith()
        repeat(100) { offer("$it") }
        Thread.sleep(200)
        assertEquals(emptyList<String>(), sent)

        link.isUp = true
        await("messages") { reported.get() == 100 }
        assertEquals((0..99).map { "$it" }, sent)
        assertEquals(0, sender.droppedCount)
        assertEquals(emptyList<String>(), warnings)
    }

    @Test
    fun `messages do not wait for a connection forever`() {
        link.isUp = false
        startWith()
        offer("old", ageSeconds = 31)
        offer("old QoS 0", qos = 0, ageSeconds = 11)
        await("old messages") { sender.droppedCount == 2L }
        // Zenoh gets them nevertheless, in case that there is a node that it has not announced
        assertEquals(listOf("old", "old QoS 0"), sent)
        offer("new", ageSeconds = 11)
        offer("new QoS 0", qos = 0)
        Thread.sleep(100)
        link.isUp = true
        await("new messages") { reported.get() == 2 }
        assertEquals(listOf("old", "old QoS 0", "new", "new QoS 0"), sent)
        // One warning for the whole outage
        assertEquals(listOf("Dropped 2 messages, because no other Zenoh node was connected"), warnings)
    }

    @Test
    fun `old QoS 0 messages are dropped if the connection is too slow`() {
        startWith()
        offer("old", ageSeconds = 11, qos = 0)
        offer("old QoS 1", ageSeconds = 60)
        await("QoS 1 message") { reported.get() == 1 }
        assertEquals(listOf("old QoS 1"), sent)
        assertTrue("$warnings", warnings.single().contains("Zenoh is too slow for the published messages, dropped [old]"))
    }

    @Test
    fun `a message is sent again if the connection breaks meanwhile`() {
        startWith { _, _ -> if (sent.size == 1) link.isUp = false }
        offer("a")
        offer("b")
        await("first attempt") { !link.isUp }
        Thread.sleep(100)
        assertEquals(listOf("a"), sent)
        assertEquals(0, reported.get())

        link.isUp = true
        await("messages") { reported.get() == 2 }
        assertEquals(listOf("a", "a", "b"), sent)
    }

    @Test
    fun `a message that Zenoh gave up is sent again after the reconnection`() {
        // From then on, Zenoh takes every message without sending it until it has closed the link
        startWith(maxBlockMs = 50) { _, _ -> if (sent.size == 1) Thread.sleep(60) }
        offer("a")
        offer("b")
        await("timeout") { !link.isUp }
        Thread.sleep(100)
        assertEquals(listOf("a"), sent)

        link.isUp = true
        await("messages") { reported.get() == 2 }
        assertEquals(listOf("a", "a", "b"), sent)
    }

    @Test
    fun `a message that takes too long for the connection is not sent again`() {
        startWith(maxBlockMs = 50) { key, _ -> if (key == "large") Thread.sleep(60) }
        offer("large", size = 100_000)
        offer("small")
        await("timeout") { !link.isUp }
        link.isUp = true
        await("message") { reported.get() == 1 }
        assertEquals(listOf("large", "small"), sent)
        assertEquals(1, sender.droppedCount)
        assertTrue("$warnings", warnings.single().contains("too slow for a message of this size, dropped [large] with 100000 bytes"))
    }

    /** A node that takes 500 messages per second if Zenoh waits for it, and 2000 that are published. Returns the number of accepted ones. */
    private fun overload(seconds: Long, maxQueued: Int, controls: MutableList<CongestionControl>): Pair<Int, Int> {
        link.isShared = true
        startWith(maxQueued = maxQueued) { _, control ->
            controls.add(control)
            if (control == CongestionControl.BLOCK) Thread.sleep(2)
        }
        val start = System.nanoTime()
        var (published, accepted) = 0 to 0
        while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(seconds)) {
            while (published < (System.nanoTime() - start) / 500_000) if (offer("${published++}")) accepted++
            Thread.sleep(1)
        }
        return published to accepted
    }

    @Test
    fun `messages wait for a slow node while the queue has room`() {
        val controls = CopyOnWriteArrayList<CongestionControl>()
        val (published, accepted) = overload(seconds = 5, maxQueued = 100_000, controls)
        assertEquals(published, accepted)
        assertEquals(setOf(CongestionControl.BLOCK), controls.toSet())
        assertEquals(emptyList<String>(), warnings)
    }

    @Test
    fun `only the slow node loses messages if the queue is full`() {
        val controls = CopyOnWriteArrayList<CongestionControl>()
        // Full after 5 seconds, when the oldest message waits for 4
        val (published, accepted) = overload(seconds = 8, maxQueued = 7_500, controls)
        assertTrue("$accepted of $published", accepted > published - 500)
        val waited = controls.takeWhile { it == CongestionControl.BLOCK }.size
        assertTrue("$waited of ${controls.size}", waited in 1_500..3_000)
        assertTrue(controls.drop(waited).all { it == CongestionControl.DROP })
        assertTrue("$warnings", warnings.any { it.contains("Slow nodes lose some") })
    }

    @Test
    fun `QoS 0 messages for a slow node do not delay the others`() {
        link.isShared = true
        // The slow node needs 1 ms for a message, and Zenoh can drop QoS 0 messages only if they are separate
        var behindMs = 0L
        val priorities = CopyOnWriteArrayList<Pair<String, Priority>>()
        startWithPriority { key, control, priority ->
            priorities.add(key to priority)
            if (priority == Priority.DATA) behindMs++
            if (control == CongestionControl.BLOCK) { Thread.sleep(behindMs); behindMs = 0 }
        }
        val start = System.nanoTime()
        var published = 0
        while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(8)) {
            while (published < (System.nanoTime() - start) / 500_000) { offer("$published", qos = if (published % 20 == 0) 1 else 0); published++ }
            Thread.sleep(1)
        }
        assertTrue("${sent.size} of $published", sent.size > published - 500)
        assertEquals((0 until sent.size).map { "$it" }, sent.toList())
        val separate = priorities.filter { it.second == Priority.DATA_LOW }
        assertTrue(separate.isNotEmpty() && separate.all { it.first.toInt() % 20 != 0 })
        assertEquals(0, sender.droppedCount)
    }

    @Test
    fun `a single node gets every message`() {
        val controls = CopyOnWriteArrayList<CongestionControl>()
        startWith(maxQueued = 10) { _, control -> controls.add(control); Thread.sleep(100) }
        // In this time, messages for more than one node would be dropped
        Thread.sleep(3_200)
        var accepted = 0
        repeat(100) { if (offer("$it", ageSeconds = 60)) accepted++ }
        assertTrue("$accepted", accepted < 20)
        await("messages") { reported.get() == accepted }
        assertEquals(setOf(CongestionControl.BLOCK), controls.toSet())
    }

    @Test
    fun `waiting messages are sent before the stop`() {
        startWith { _, _ -> Thread.sleep(10) }
        repeat(50) { offer("$it") }
        assertTrue(sender.close())
        assertEquals(50, reported.get())
    }

    @Test
    fun `the stop does not wait for a blocked message`() {
        start(JsonObject())
        offer("waiting")
        val start = System.nanoTime()
        assertFalse(sender.close())
        val durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
        assertTrue("$durationMs ms", durationMs in 2_000..3_500)
        assertEquals(listOf("Discarded 1 messages that Zenoh could not send before the stop"), warnings)
    }

    @Test
    fun `the stop does not wait for a connection`() {
        link.isUp = false
        startWith()
        repeat(50) { offer("$it") }
        val start = System.nanoTime()
        assertTrue(sender.close())
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 1_000)
        assertEquals(listOf("Dropped 50 messages, because no other Zenoh node was connected"), warnings)
    }

    @Test
    fun `the stop does not drop the messages that wait for more nodes`() {
        link.isUp = false
        link.hasNodes = true
        startWith()
        val keys = (1..50).map { "$it" }
        keys.forEach { offer(it) }
        assertEquals(emptyList<String>(), sent)
        assertTrue(sender.close())
        assertEquals(keys, sent)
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
