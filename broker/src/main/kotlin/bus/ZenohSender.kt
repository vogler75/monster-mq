package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import io.vertx.core.json.JsonObject
import io.zenoh.qos.CongestionControl
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import java.util.logging.Logger

/**
 * Sends messages in the order of [offer] on one thread of its own, because Zenoh can block for seconds on a congested
 * link. The queue is bounded, so a link that stays congested loses messages instead of using up the memory.
 */
internal class ZenohSender(
    private val limits: Limits,
    private val logger: Logger,
    private val send: (Item, CongestionControl) -> Unit
) {
    class Limits(config: JsonObject) {
        private val congestionControl: String = config.getString("CongestionControl", "QOS").uppercase()
        val maxQueued: Int = config.getInteger("MaxQueued", 100_000)
        val maxQueuedBytes: Long = config.getLong("MaxQueuedMb", 64L) * 1024 * 1024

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

    class Item(val key: String, val message: BrokerMessage, val onSent: () -> Unit) {
        // The constant stands for the topic, the metadata and the objects themselves
        val bytes: Long = message.payload.size + 512L
    }

    private val queue = LinkedBlockingQueue<Item>(limits.maxQueued)
    private val queuedBytes = AtomicLong()
    private val dropped = AtomicLong()
    private val dropWarning = RateLimitedWarning(logger)
    @Volatile private var isClosing = false
    private val thread = Thread(::run, "zenoh-sender").apply { isDaemon = true }

    val droppedCount: Long get() = dropped.get()

    fun start() = thread.start()

    /** Does not block. Returns false if the message is dropped, because too many are waiting. */
    fun offer(item: Item): Boolean {
        // The second half of the queue is kept for QoS 1 and 2, so that QoS 0 messages cannot push them out
        val share = if (item.message.qosLevel == 0) 2 else 1
        val isAccepted = !isClosing &&
            (queue.isEmpty() || queue.size < limits.maxQueued / share && queuedBytes.get() + item.bytes <= limits.maxQueuedBytes / share) &&
            queue.offer(item)
        if (isAccepted) {
            queuedBytes.addAndGet(item.bytes)
        } else {
            val count = dropped.incrementAndGet()
            dropWarning.warn { "Zenoh is too slow for the published messages, dropped [${item.message.topicName}], $count messages in total" }
        }
        return isAccepted
    }

    private fun run() {
        while (true) {
            val item = queue.poll(POLL_MS, TimeUnit.MILLISECONDS) ?: if (isClosing) return else continue
            queuedBytes.addAndGet(-item.bytes)
            send(item, limits.congestionControl(item.message.qosLevel))
        }
    }

    /** Sends the waiting messages for a limited time and ends the thread. */
    fun close() {
        isClosing = true
        thread.join(DRAIN_MS)
        if (thread.isAlive) {
            val count = queue.size
            queue.clear()
            if (count > 0) logger.warning("Discarded $count messages that Zenoh could not send before the stop")
            // A put that waits for a congested link must end before the session is closed
            thread.join(MAX_BLOCK_MS)
        }
    }

    private companion object {
        const val POLL_MS = 100L
        const val DRAIN_MS = 2_000L
        // Zenoh gives up on a blocked message after 5 seconds
        const val MAX_BLOCK_MS = 6_000L
    }
}
