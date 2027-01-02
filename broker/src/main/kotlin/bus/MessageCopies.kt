package at.rocworks.bus

import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.data.MessageOrigin
import at.rocworks.peerlink.SessionTimes
import java.time.Instant
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * Applies a message once although several links deliver a copy of it, and makes sure that the newest message of a topic
 * is the last one.
 *
 * The first copy is applied. After an outage of one link this can be an older message, which arrives after a newer one.
 * It is applied too, because nothing may get lost, but then the retained message and the subscribers have an outdated
 * value. So the next copy of the newest message, which follows on the same link, is applied a second time.
 *
 * @param source the name of this broker in the origin of its messages, if it has no PeerLink NodeId
 */
class MessageCopies(
    val source: String,
    maxSize: Int = 100_000,
    ttlMs: Long = 300_000,
    clockMs: () -> Long = { TimeUnit.NANOSECONDS.toMillis(System.nanoTime()) }
) {
    /** The topic is part of it, because Zenoh can deliver a message with another topic than PeerLink. */
    private data class Copy(val stream: Stream, val number: Long)

    /** The messages of one source for one topic. With a hash, so that long names do not use up the memory. */
    private data class Stream(val source: String, val topicHash: Long)

    private class Newest(val number: Long, val appliedAt: Long)

    /** Keeps the entries that were used last. They do not expire, because they have to outlast any outage. */
    private class Recent<K, V>(private val maxSize: Int) : LinkedHashMap<K, V>(16, 0.75f, true) {
        override fun removeEldestEntry(eldest: Map.Entry<K, V>): Boolean = size > maxSize
    }

    private val seen = SeenMessages<Copy>(maxSize, ttlMs, clockMs)
    private val newest = Recent<Stream, Newest>(maxSize)
    /** When a message that is not the newest one was applied to a topic. */
    private val outdatedAt = Recent<Long, Long>(maxSize)
    private var applied = 0L
    private val topicLocks = Array(256) { ReentrantLock() }

    /**
     * Calls [apply] with [message] or, for the second time, with a copy of it. Returns false if it is not needed. Two
     * messages of a topic are never applied at the same time, so they keep their order.
     */
    fun applyOnce(message: BrokerMessage, apply: (BrokerMessage) -> Unit): Boolean {
        val origin = message.origin
        if (origin == null) {
            apply(message)
            return true
        }
        val stream = Stream(origin.source, SessionTimes.hashId(message.topicName))
        val copy = Copy(stream, origin.number)
        return withTopicLock(stream.topicHash) {
            val (previous, isOutdated) = synchronized(newest) {
                val previous = newest[stream]
                previous to (previous != null && (outdatedAt[stream.topicHash] ?: 0) > previous.appliedAt)
            }
            when {
                copy !in seen && origin.number != previous?.number -> {
                    apply(message)
                    seen.add(copy)
                }
                previous == null || origin.number < previous.number -> return false
                origin.number == previous.number && !isOutdated -> return false
                else -> apply(message.copy(messageUuid = Utils.getUuid()))
            }
            synchronized(newest) {
                applied++
                if (previous != null && origin.number < previous.number) outdatedAt[stream.topicHash] = applied
                else newest[stream] = Newest(origin.number, applied)
            }
            true
        }
    }

    /** Calls [apply] with a message that can be older than those that were already applied to its topic. */
    fun applySnapshot(message: BrokerMessage, apply: (BrokerMessage) -> Unit) {
        val topicHash = SessionTimes.hashId(message.topicName)
        withTopicLock(topicHash) {
            apply(message)
            synchronized(newest) { outdatedAt[topicHash] = ++applied }
        }
    }

    /** Not synchronized, because PeerLink uses virtual threads and applying a message can block. */
    private inline fun <T> withTopicLock(topicHash: Long, action: () -> T): T =
        topicLocks[Math.floorMod(topicHash, topicLocks.size)].withLock(action)

    companion object {
        // Starts with the time, so that the numbers also increase across restarts
        private val lastNumber = AtomicLong(Instant.now().let { it.epochSecond * 1_000_000_000 + it.nano })

        /** The origin for a message that is published on this broker. */
        fun newOrigin(source: String): MessageOrigin = MessageOrigin(source, lastNumber.incrementAndGet())
    }
}
