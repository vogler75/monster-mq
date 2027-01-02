package at.rocworks.handlers

import at.rocworks.Utils
import io.vertx.core.Context
import io.vertx.core.Future
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Entries waiting to be written to a store. They are written in batches, one at a time and in their order,
 * and a failed batch is repeated before the next one. There is no thread that waits for entries: [add]
 * starts a write when none is running, so an idle queue needs nothing and does not delay the others.
 *
 * @param capacity 0 for an unbounded queue
 */
internal class WriteQueue<T>(private val name: String, private val capacity: Int, private val itemSize: (T) -> Long = { 0 }) {
    private val logger = Utils.getLogger(this::class.java)
    private val queue = LinkedBlockingQueue<T>()
    private val isIdle = AtomicBoolean(false) // not before start

    private lateinit var context: Context
    private lateinit var write: (List<T>) -> Future<Void>
    private var batchSize = 0
    private var lastCheckTime = System.currentTimeMillis()

    val size: Int get() = queue.size
    val isFull: Boolean get() = capacity != 0 && queue.size >= capacity
    val capacityLabel: String get() = if (capacity == 0) "unbounded" else capacity.toString()

    /**
     * @param isForced also if the queue is full, for an entry whose sender stops until there is space again
     * @throws IllegalStateException if the queue is full
     */
    fun add(item: T, isForced: Boolean = false) {
        if (isFull && !isForced) throw IllegalStateException("Queue full")
        queue.add(item)
        if (isIdle.get()) startIfIdle()
    }

    /** Also writes what was added before. [write] is called on the context. */
    fun start(context: Context, batchSize: Int, write: (List<T>) -> Future<Void>) {
        logger.fine { "Start [$name]" }
        this.context = context
        this.batchSize = batchSize
        this.write = write
        context.runOnContext { writeNext() }
    }

    private fun startIfIdle() {
        if (isIdle.compareAndSet(true, false)) context.runOnContext { writeNext() }
    }

    private fun writeNext() {
        val batch = nextBatch()
        if (batch.isEmpty()) {
            isIdle.set(true)
            // An entry that was added just before did not start a write
            if (queue.isNotEmpty()) startIfIdle()
            return
        }
        writeBatch(batch, 1)

        val currentTime = System.currentTimeMillis()
        if (currentTime - lastCheckTime >= 1000 && queue.size > 1000) { // TODO: configurable
            logger.warning("Queue [$name] size [${queue.size}] [${Utils.getCurrentFunctionName()}]")
            lastCheckTime = currentTime
        }
    }

    private fun nextBatch(): List<T> {
        val batch = ArrayList<T>()
        var bytes = 0L
        while (batch.size < batchSize && bytes < MAX_BATCH_BYTES) {
            val item = queue.poll() ?: break
            batch.add(item)
            bytes += itemSize(item)
        }
        return batch
    }

    private fun writeBatch(batch: List<T>, attempt: Int) {
        // An exception counts as a failed write
        Future.future<Void> { promise -> write(batch).onComplete(promise) }.onComplete { ar ->
            if (ar.succeeded()) {
                context.runOnContext { writeNext() }
            } else {
                logger.severe("Worker [$name] failed to persist batch of ${batch.size} items (attempt $attempt): ${ar.cause()?.message}")
                val backoff = (100L * attempt).coerceAtMost(2000L)
                context.owner().setTimer(backoff) { context.runOnContext { writeBatch(batch, attempt + 1) } }
            }
        }
    }

    companion object {
        // Limit of one write to the queue. A database can reject a larger one (MonsterDB accepts
        // 16 MiB and 100,000 rows per commit), and the same batch would then fail forever.
        const val MAX_BATCH_BYTES = 8L shl 20
    }
}
