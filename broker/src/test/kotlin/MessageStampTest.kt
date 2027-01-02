package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import org.apache.commons.net.ntp.TimeStamp
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ObjectStreamClass
import java.time.Instant

class MessageStampTest {
    private fun message(topic: String, clientId: String, stamp: Long?) =
        BrokerMessage(topicName = topic, payload = ByteArray(0), qosLevel = 0, isRetain = false, clientId = clientId, stamp = stamp)

    @Test
    fun `stamps of one millisecond are different and keep the time`() {
        val time = Instant.ofEpochMilli(1_700_000_000_123)
        val stamps = List(999_999) { MessageStamp.next(time) }
        assertEquals(stamps.size, stamps.toSet().size)
        assertTrue(stamps.all { MessageStamp.isStamp(it) && it / 1_000_000 == time.toEpochMilli() })
        assertFalse(MessageStamp.isStamp(time.toEpochMilli() * 1_000_000))
    }

    @Test
    fun `consecutive router times give different stamps`() {
        val first = 0x6b37fbaf76669ec0L
        val stamps = (0L..1_000L).map { MessageStamp.of(TimeStamp(first + it)) }
        assertEquals(stamps.size, stamps.toSet().size)
        assertTrue(stamps.all(MessageStamp::isStamp))
        assertEquals(stamps.first(), MessageStamp.of(TimeStamp(first)))
    }

    @Test
    fun `the link id depends on client, topic and stamp`() {
        val id = MessageStamp.linkId(message("a/b", "c", 5))
        assertEquals(id, MessageStamp.linkId(message("a/b", "c", 5)))
        listOf(message("a/b", "c", 6), message("a/c", "c", 5), message("a/b", "d", 5), message("a/", "bc", 5))
            .forEach { assertNotEquals(id, MessageStamp.linkId(it)) }
        // PeerLink names a missing client this way
        assertEquals(MessageStamp.linkId(message("a", "inline", 5)), MessageStamp.linkId(message("a", "", 5)))
        message("a", "c", null).let { assertEquals(it.messageUuid, MessageStamp.linkId(it)) }
    }

    @Test
    fun `messages in disk queues of earlier versions stay readable`() {
        assertEquals(-1850992759868744140L, ObjectStreamClass.lookup(BrokerMessage::class.java).serialVersionUID)
    }
}
