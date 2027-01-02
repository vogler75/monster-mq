package at.rocworks.bus

import java.util.concurrent.TimeUnit
import java.util.logging.Logger

/**
 * Decides when Zenoh may drop messages for a slow node. Otherwise Zenoh waits until the slowest node has taken a
 * message, and the messages for all other nodes wait as well. That is right as long as they fit into the queue. But if
 * it is full, only the slow nodes shall lose messages, and not all of them. QoS 0 messages do not have to fill the
 * queue for this. They only need a way of their own, so that Zenoh can drop them without delaying the other ones. Not
 * thread-safe.
 */
internal class SlowNodeGuard(
    private val logger: Logger,
    private val clockMs: () -> Long = { TimeUnit.NANOSECONDS.toMillis(System.nanoTime()) }
) {
    private var waitsSince = clockMs()
    private var dropsSince: Long? = null
    private var separateUntil = waitsSince
    private val separateWarning = RateLimitedWarning(logger, intervalMs = 600_000)
    /** What the slowest node has taken before messages were dropped for it, in bytes per millisecond. */
    private var slowestSpeed = 0.0
    /** When the slowest node would be done with all messages that were sent since then. */
    private var slowestDoneAt = 0.0
    private var bytesPerMs = 0.0
    private var nextAt = 0.0

    /**
     * @param ageMs how long the next message has been waiting
     * @param sentBytes the size of all messages that were sent in this time
     * @param publishedBytes the size of all messages that were published in this time
     * @param isFull whether the queue has no room for further messages
     */
    fun mayDrop(ageMs: Long, sentBytes: Long, publishedBytes: Long, isFull: Boolean): Boolean {
        val now = clockMs()
        val since = dropsSince
        if (since == null) {
            val waitedMs = minOf(ageMs, now - waitsSince)
            if (!isFull || waitedMs <= MAX_BURST_MS) return false
            slowestSpeed = sentBytes.toDouble() / waitedMs
            // The slowest node is already catching up
            if (publishedBytes.toDouble() / ageMs <= slowestSpeed) return false
            dropsSince = now
            slowestDoneAt = now + MAX_BEHIND_MS
            bytesPerMs = 0.0
            logger.warning("Zenoh is too slow for the published messages. Slow nodes lose some until less is published, so that the others do not have to wait for them")
        } else if (slowestDoneAt <= now || now - since >= MAX_DROP_MS) {
            logger.info("Zenoh waits for slow nodes again")
            waitAgain()
            return false
        }
        // If there is room, a burst is sent slowly enough that the other nodes can take it
        bytesPerMs = maxOf(bytesPerMs, CATCH_UP_SPEED * publishedBytes / maxOf(ageMs, if (isFull) 1 else MIN_MEASURED_MS))
        return true
    }

    /**
     * Whether the next message has to wait, although messages may be dropped. Otherwise it counts as sent. The queue
     * is sent only a bit faster than it was filled, because at full speed the other nodes would lose messages too.
     */
    fun isTooEarly(bytes: Long): Boolean {
        val now = clockMs()
        if (nextAt > now) return true
        nextAt = (maxOf(nextAt, now - MAX_AHEAD_MS) + bytes / bytesPerMs).coerceAtMost(now + MAX_PAUSE_MS)
        slowestDoneAt = (maxOf(slowestDoneAt, now.toDouble()) + bytes / slowestSpeed).coerceAtMost(now + MAX_BEHIND_MS)
        return false
    }

    /**
     * Whether a QoS 0 message shall not wait for QoS 1 and 2 messages in front of it. Then it can arrive before or
     * after them, so this is only for the case that messages have been waiting for too long.
     */
    fun isSeparate(ageMs: Long): Boolean {
        val now = clockMs()
        val isLate = minOf(ageMs, now - waitsSince) > MAX_BURST_MS
        if (isLate && now >= separateUntil) {
            separateUntil = now + SEPARATE_MS
            separateWarning.warn { "Zenoh is too slow for the published messages. For a minute, slow nodes lose QoS 0 messages first, and these keep no order with the other ones" }
        }
        return now < separateUntil
    }

    /** No message may be dropped until the next ones have been waiting for too long. */
    fun waitAgain() {
        waitsSince = clockMs()
        dropsSince = null
        separateUntil = waitsSince
    }

    private companion object {
        // A single burst that is larger than the queue should be over by then
        const val MAX_BURST_MS = 3_000L
        const val MAX_BEHIND_MS = 30_000.0
        // The node can have become faster in the meantime, and nobody knows
        const val MAX_DROP_MS = 600_000L
        // Not longer than needed after a single burst, because of the order
        const val SEPARATE_MS = 60_000L
        const val CATCH_UP_SPEED = 1.25
        const val MIN_MEASURED_MS = 10_000L
        const val MAX_AHEAD_MS = 20.0
        const val MAX_PAUSE_MS = 1_000.0
    }
}
