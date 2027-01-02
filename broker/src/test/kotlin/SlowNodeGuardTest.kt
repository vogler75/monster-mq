package at.rocworks.bus

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger

class SlowNodeGuardTest {
    private var now = 0L
    private val logs = mutableListOf<String>()
    private val logger = Logger.getAnonymousLogger().apply {
        useParentHandlers = false
        addHandler(object : Handler() {
            override fun publish(record: LogRecord) { logs.add(record.message) }
            override fun flush() {}
            override fun close() {}
        })
    }
    private val guard = SlowNodeGuard(logger) { now }

    /** The slowest node takes 100 bytes per millisecond. */
    private fun mayDrop(ageMs: Long, isFull: Boolean, publishedPerMs: Long = 200) =
        guard.mayDrop(ageMs, sentBytes = ageMs * 100, publishedBytes = ageMs * publishedPerMs, isFull)

    @Test
    fun `messages wait for the slowest node until the queue is full`() {
        now = 100_000
        assertFalse(mayDrop(ageMs = 90_000, isFull = false))
        // A burst that is larger than the queue
        assertFalse(mayDrop(ageMs = 3_000, isFull = true))
        assertEquals(emptyList<String>(), logs)
        assertTrue(mayDrop(ageMs = 3_001, isFull = true))
        // Also the next ones, which do not have to wait any more
        assertTrue(mayDrop(ageMs = 0, isFull = false))
        assertTrue(logs.toString(), logs.single().contains("Slow nodes lose some"))
    }

    @Test
    fun `no message is dropped while the slowest node catches up`() {
        now = 100_000
        assertFalse(mayDrop(ageMs = 31_000, isFull = true, publishedPerMs = 99))
        assertTrue(mayDrop(ageMs = 31_000, isFull = true, publishedPerMs = 101))
    }

    @Test
    fun `messages that are old because of an interruption are not dropped`() {
        now = 100_000
        guard.waitAgain()
        assertFalse(mayDrop(ageMs = 30_000, isFull = true))
        now += 3_000
        assertFalse(mayDrop(ageMs = 30_000, isFull = true))
        now += 1
        assertTrue(guard.mayDrop(ageMs = 30_000, sentBytes = 1_000, publishedBytes = 1_000_000, isFull = true))
        // Neither if messages were dropped before
        guard.waitAgain()
        assertFalse(mayDrop(ageMs = 30_000, isFull = true))
    }

    @Test
    fun `QoS 0 messages are separate after others have been waiting for too long`() {
        now = 100_000
        assertFalse(guard.isSeparate(ageMs = 3_000))
        assertTrue(guard.isSeparate(ageMs = 3_001))
        now += 59_999
        assertTrue(guard.isSeparate(ageMs = 0))
        now += 1
        assertFalse(guard.isSeparate(ageMs = 0))
        assertTrue(logs.toString(), logs.single().contains("slow nodes lose QoS 0 messages first"))
        // Messages that are old because of an interruption keep their order
        assertTrue(guard.isSeparate(ageMs = 5_000))
        guard.waitAgain()
        assertFalse(guard.isSeparate(ageMs = 30_000))
    }

    /** Publishes for some time and returns how long messages may be dropped. */
    private fun dropSeconds(publishedPerMs: Long, seconds: Long): Double {
        now += 100_000
        assertTrue(mayDrop(ageMs = 5_000, isFull = true))
        val start = now
        while (mayDrop(ageMs = 0, isFull = false)) {
            if (now - start < seconds * 1_000) assertFalse(guard.isTooEarly(publishedPerMs * 100))
            now += 100
        }
        assertEquals("Zenoh waits for slow nodes again", logs.last())
        return (now - start) / 1_000.0
    }

    @Test
    fun `messages wait again when the slowest node can take them`() {
        // It needs 30 seconds for what was published before
        assertEquals(30.0, dropSeconds(publishedPerMs = 0, seconds = 0), 1.0)
        // 90 more per millisecond than it has taken. It needs no longer than 30 seconds, because Zenoh drops the rest
        assertEquals(120.0 + 30, dropSeconds(publishedPerMs = 190, seconds = 120), 1.0)
    }

    @Test
    fun `a node that stays slow gets another chance`() {
        assertEquals(600.0, dropSeconds(publishedPerMs = 190, seconds = 10_000), 1.0)
    }

    /** Sends [count] messages of 1,000 bytes that were published with the given distance, and returns the seconds for it. */
    private fun sendSeconds(count: Int, everyMs: Long, isFull: Boolean): Double {
        val start = now
        for (i in 0 until count) {
            val publishedAt = start - (count - i) * everyMs
            while (guard.mayDrop(now - publishedAt, i * 1_000L, (count - i) * 1_000L, isFull) && guard.isTooEarly(1_000)) now++
        }
        return (now - start) / 1_000.0
    }

    @Test
    fun `the queue is sent a bit faster than it was filled`() {
        now = 100_000
        // Published in 5 seconds
        assertEquals(4.0, sendSeconds(count = 1_000, everyMs = 5, isFull = true), 0.2)
    }

    @Test
    fun `a burst is sent over some seconds`() {
        now = 100_000
        assertTrue(guard.mayDrop(ageMs = 5_000, sentBytes = 500, publishedBytes = 5_000, isFull = true))
        assertEquals(8.0, sendSeconds(count = 1_000, everyMs = 0, isFull = false), 0.2)
    }

    @Test
    fun `a large message does not stop the other ones`() {
        now = 100_000
        assertTrue(mayDrop(ageMs = 4_000, isFull = true))
        assertFalse(guard.isTooEarly(10_000_000))
        assertTrue(guard.isTooEarly(1))
        now += 1_000
        assertFalse(guard.isTooEarly(1))
    }
}
