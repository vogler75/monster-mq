package at.rocworks

import at.rocworks.handlers.WriteQueue
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread

class WriteQueueTest {
    private val vertx = Vertx.vertx()

    @After
    fun tearDown() { vertx.close() }

    @Test
    fun `no entry waits forever while many threads add entries`() {
        val (threads, count) = 8 to 20_000
        val written = CountDownLatch(threads * count)
        val next = IntArray(threads)
        val (running, errors) = AtomicInteger() to AtomicInteger()
        val queue = WriteQueue<Pair<Int, Int>>("Test", 0)
        queue.start(vertx.getOrCreateContext(), 100) { batch ->
            if (running.incrementAndGet() != 1) errors.incrementAndGet()
            batch.forEach { (thread, n) -> if (next[thread]++ != n) errors.incrementAndGet(); written.countDown() }
            // Ends at once or on another thread
            val end = { running.decrementAndGet(); Unit }
            if (batch.size % 2 == 0) Future.succeededFuture<Void>().also { end() }
            else vertx.executeBlocking<Void>({ end(); null }, false)
        }
        (0 until threads).map { t -> thread { for (n in 0 until count) { queue.add(Pair(t, n)); if (n % 50 == 0) Thread.sleep(0, 1000) } } }.forEach { it.join() }
        assertTrue("${written.count} entries are missing", written.await(20, TimeUnit.SECONDS))
        assertEquals(0, errors.get())
        assertEquals(0, queue.size)
    }

    @Test
    fun `batches are limited and entries from before the start are written`() {
        val batches = CopyOnWriteArrayList<List<Int>>()
        val queue = WriteQueue<Int>("Test", 0) { if (it == 7) WriteQueue.MAX_BATCH_BYTES else 1 }
        (1..12).forEach(queue::add)
        queue.start(vertx.getOrCreateContext(), 5) { batches.add(it); Future.succeededFuture() }
        val deadline = System.nanoTime() + 10_000_000_000
        while (batches.sumOf { it.size } < 12 && System.nanoTime() < deadline) Thread.sleep(5)
        assertEquals(listOf((1..5).toList(), listOf(6, 7), (8..12).toList()), batches)
    }

    @Test
    fun `a full queue rejects entries`() {
        val isStarted = CountDownLatch(1)
        val queue = WriteQueue<Int>("Test", 2)
        queue.add(1)
        queue.start(vertx.getOrCreateContext(), 10) { isStarted.countDown(); Promise.promise<Void>().future() }
        assertTrue(isStarted.await(10, TimeUnit.SECONDS))
        queue.add(2)
        queue.add(3)
        assertThrows(IllegalStateException::class.java) { queue.add(4) }
        assertEquals("2", queue.capacityLabel)
        assertTrue(queue.isFull)
        queue.add(4, isForced = true)
        assertEquals(3, queue.size)
    }
}
