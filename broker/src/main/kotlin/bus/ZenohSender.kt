package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import io.vertx.core.json.JsonObject
import io.zenoh.qos.CongestionControl
import io.zenoh.qos.Priority
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.logging.Logger

/**
 * Sends messages in the order of [offer] on one thread of its own, because Zenoh can block for seconds on a congested
 * link. Without a connection the messages wait for some time. The queue is bounded, so if that takes too long,
 * messages are lost instead of using up the memory.
 *
 * @param maxBlockMs after this time, Zenoh gives up a blocked message and closes the link
 * @param send hands the message to Zenoh, or returns false if that is not possible at all
 */
internal class ZenohSender(
    private val limits: Limits,
    private val logger: Logger,
    private val link: Link,
    private val maxBlockMs: Long,
    private val send: (Item, CongestionControl, Priority) -> Boolean
) {
    class Limits(config: JsonObject) {
        private val congestionControl: String = config.getString("CongestionControl", "QOS").uppercase()
        val maxQueued: Int = config.getInteger("MaxQueued", 100_000)
        val maxQueuedBytes: Long = config.getLong("MaxQueuedMb", 64L) * 1024 * 1024
        /** Whether a slow node can lose QoS 1 and 2 messages too, so that the other nodes do not have to wait for it. */
        val sparesOtherNodes: Boolean = congestionControl == "QOS"

        init {
            require(congestionControl in setOf("QOS", "DROP", "BLOCK")) { "Zenoh.Publish.CongestionControl must be QOS, DROP or BLOCK" }
            require(maxQueued > 0) { "Zenoh.Publish.MaxQueued must be greater than zero" }
            require(maxQueuedBytes > 0) { "Zenoh.Publish.MaxQueuedMb must be greater than zero" }
        }

        fun congestionControl(qos: Int): CongestionControl = when (congestionControl) {
            "DROP" -> CongestionControl.DROP
            "BLOCK" -> CongestionControl.BLOCK
            else -> if (qos == 0) CongestionControl.DROP else CongestionControl.BLOCK
        }
    }

    /** The connection to the other nodes. */
    interface Link {
        /** If not, Zenoh takes every message and sends it to nobody. */
        val isUp: Boolean
        /** Whether there is another node, even if it may not have subscribed yet. */
        val hasNodes: Boolean
        /** Whether a slow node can hold up messages for other ones. */
        val isShared: Boolean
        /** Zenoh has given up this number of links in the last [durationMs], but reports that only some seconds later. */
        fun onTimeout(links: Int, durationMs: Long)
    }

    class Item(val key: String, val message: BrokerMessage, private val createdAt: Long = System.nanoTime(), val onSent: () -> Unit) {
        // The constant stands for the topic, the metadata and the objects themselves
        val bytes: Long = message.payload.size + 512L
        val ageMs: Long get() = elapsedMs(createdAt)
        /** What was waiting, and what had been published in total, before this message. */
        var bytesAhead = 0L
        var publishedAt = 0L
    }

    private val queue = LinkedBlockingQueue<Item>(limits.maxQueued)
    private val queuedBytes = AtomicLong()
    private val publishedBytes = AtomicLong()
    /** Since the last message was sent, one with QoS 1 or 2 did not fit into the queue. */
    private val isFull = AtomicBoolean()
    private val dropped = AtomicLong()
    private val droppedInOutage = AtomicLong()
    private val dropWarning = RateLimitedWarning(logger)
    private val slowNodes = SlowNodeGuard(logger)
    @Volatile private var isClosing = false
    @Volatile private var isStopped = false
    private val thread = Thread(::run, "zenoh-sender").apply { isDaemon = true }

    val droppedCount: Long get() = dropped.get()
    val isCongested: Boolean get() = queue.size > limits.maxQueued / 4 || queuedBytes.get() > limits.maxQueuedBytes / 4

    fun start() = thread.start()

    /** Does not block. Returns false if the message is dropped, because too many are waiting. */
    fun offer(item: Item): Boolean {
        if (isStopped) return false
        item.bytesAhead = queuedBytes.get()
        item.publishedAt = publishedBytes.getAndAdd(item.bytes)
        // QoS 0 messages must not push out the other ones
        val share = if (item.message.qosLevel == 0) 2 else 1
        val isAccepted =
            (queue.isEmpty() || queue.size < limits.maxQueued / share && queuedBytes.get() + item.bytes <= limits.maxQueuedBytes / share) &&
            queue.offer(item)
        if (isAccepted) queuedBytes.addAndGet(item.bytes)
        else {
            if (share == 1) isFull.set(true)
            drop(item)
        }
        return isAccepted
    }

    private fun drop(item: Item) {
        val count = dropped.incrementAndGet()
        if (link.isUp) dropWarning.warn { "Zenoh is too slow for the published messages, dropped [${item.message.topicName}], $count messages in total" }
        else droppedInOutage.incrementAndGet()
    }

    /** Zenoh needs the time of all its parts, so it would give up this message and close the link again and again. */
    private fun dropTooLarge(item: Item) {
        val count = dropped.incrementAndGet()
        dropWarning.warn { "The link to the other Zenoh node is too slow for a message of this size, dropped [${item.message.topicName}] with ${item.message.payload.size} bytes, $count messages in total" }
    }

    private fun run() {
        while (true) {
            // While the broker stops, a few messages that are already acknowledged can still be on their way to the bus
            val item = queue.poll(POLL_MS, TimeUnit.MILLISECONDS) ?: if (isClosing) break else continue
            queuedBytes.addAndGet(-item.bytes)
            deliver(item)
        }
        reportOutage()
    }

    /** A broker that stops does not wait until the other nodes have subscribed. */
    private fun isConnected() = link.isUp || isClosing && link.hasNodes

    private fun deliver(item: Item) {
        val configured = limits.congestionControl(item.message.qosLevel)
        val isDroppable = configured == CongestionControl.DROP
        while (true) {
            val isTooOld = item.ageMs > if (isDroppable) MAX_DROPPABLE_AGE_MS else MAX_WAIT_MS
            if (isConnected()) {
                val mayDrop = limits.sparesOtherNodes && link.isShared &&
                    slowNodes.mayDrop(item.ageMs, item.bytesAhead, publishedBytes.get() - item.publishedAt, isFull.getAndSet(false))
                if (mayDrop && !isClosing && slowNodes.isTooEarly(item.bytes)) {
                    Thread.sleep(1)
                    continue
                }
                if (isDroppable && isTooOld && !mayDrop) return drop(item)
                val control = if (mayDrop) CongestionControl.DROP else configured
                // Zenoh sends the priorities independently of each other, so QoS 1 and 2 messages need not wait for the other ones
                val isSeparate = isDroppable && limits.sparesOtherNodes && link.isShared && slowNodes.isSeparate(item.ageMs)
                val priority = if (isSeparate) Priority.DATA_LOW else Priority.DATA
                val start = System.nanoTime()
                if (!send(item, control, priority)) return
                val durationMs = elapsedMs(start)
                // Zenoh waits for one link after the other
                val timeouts = (durationMs / maxBlockMs).toInt()
                if (timeouts > 0 && control == CongestionControl.BLOCK) link.onTimeout(timeouts, durationMs)
                // Only a client waits so long before a drop. That was its only link, so nobody has got the message
                val isDropped = timeouts > 0 && control == CongestionControl.DROP
                if (isDropped && isDroppable) return drop(item)
                if (!isDropped && isConnected()) {
                    item.onSent()
                    return reportOutage()
                }
                // The connection broke while Zenoh was sending, so the message is most likely lost
                if (timeouts > 0 && item.bytes > MAX_REPEATED_BYTES) return dropTooLarge(item)
            }
            slowNodes.waitAgain()
            if (isTooOld || isClosing) {
                // There can be a node that Zenoh has not announced
                if (!isClosing) send(item, configured, Priority.DATA)
                return drop(item)
            }
            Thread.sleep(LINK_POLL_MS)
        }
    }

    private fun reportOutage() {
        val count = droppedInOutage.getAndSet(0)
        if (count > 0) warn("Dropped $count messages, because no other Zenoh node was connected")
    }

    private fun warn(message: String) {
        // When the process ends, Java removes the log handlers before the waiting messages are sent
        if (Logger.getLogger("").handlers.isEmpty()) System.err.println("[WARNING][${logger.name}] $message")
        else logger.warning(message)
    }

    /** Sends the waiting messages for a limited time. Returns false if Zenoh is still busy with one of them. */
    fun close(): Boolean {
        val isCongested = queue.isNotEmpty()
        isClosing = true
        thread.join(DRAIN_MS)
        isStopped = true
        if (thread.isAlive) {
            val count = queue.size
            queue.clear()
            if (count > 0) warn("Discarded $count messages that Zenoh could not send before the stop")
            // Only a message that is not blocked. Zenoh would wait much longer for another one
            thread.join(MAX_SEND_MS)
        } else if (isCongested && isConnected()) {
            // The last messages are still in the network buffers, and the other node can reset a closed connection
            Thread.sleep(NETWORK_MS)
        }
        return !thread.isAlive
    }

    private companion object {
        const val POLL_MS = 100L
        const val LINK_POLL_MS = 20L
        const val DRAIN_MS = 2_000L
        const val NETWORK_MS = 1_000L
        const val MAX_SEND_MS = 500L
        const val MAX_WAIT_MS = 30_000L
        const val MAX_DROPPABLE_AGE_MS = 10_000L
        // Larger ones are sent in several parts
        const val MAX_REPEATED_BYTES = 65_536L

        fun elapsedMs(since: Long): Long = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - since)
    }
}
