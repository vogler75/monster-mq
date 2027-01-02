package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import org.apache.commons.net.ntp.TimeStamp
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

/**
 * Identifies a message on all links between brokers. PeerLink has no field for a message id, but it carries the
 * publication time in nanoseconds, while the broker only uses milliseconds. A stamp is this time with a sequence
 * number from 1 to 999,999 in the unused digits. Consumers that do not know stamps, such as Edge, see a normal time.
 */
internal object MessageStamp {
    private const val NS_PER_MS = 1_000_000L
    private const val NUMBERS = NS_PER_MS - 1
    private val sequence = AtomicLong(System.nanoTime() and Int.MAX_VALUE.toLong())

    fun next(time: Instant): Long = time.toEpochMilli() * NS_PER_MS + sequence.incrementAndGet() % NUMBERS + 1

    /** The stamp of a message from a native application: every broker derives the same one from the time of the router. */
    fun of(time: TimeStamp): Long = time.time * NS_PER_MS + time.fraction % NUMBERS + 1

    /** Brokers without stamps send whole milliseconds. */
    fun isStamp(publishNs: Long): Boolean = publishNs > 0 && publishNs % NS_PER_MS != 0L

    /** The same for all copies of [message], whether they arrive through PeerLink or Zenoh. */
    fun linkId(message: BrokerMessage): String {
        val stamp = message.stamp ?: return message.messageUuid
        // The topic and the client keep messages of different brokers with the same number apart
        return UUID(hash(message.topicName, message.clientId.ifEmpty { "inline" }), stamp).toString()
    }

    /** FNV-1a */
    private fun hash(vararg parts: String): Long {
        var hash = -3750763034362895579L
        for (part in parts) {
            for (char in part) hash = (hash xor char.code.toLong()) * 1099511628211L
            hash = (hash xor 0xFFFFF) * 1099511628211L
        }
        return hash
    }
}
