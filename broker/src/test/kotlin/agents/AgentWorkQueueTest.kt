package at.rocworks.agents

import io.vertx.core.Vertx
import org.junit.Assert.*
import org.junit.Test
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit.SECONDS

class AgentWorkQueueTest {
    @Test
    fun boundsWaitingWorkAndOnlyReturnsToReadyWhenIdle() = withQueue { queue, health ->
        val releaseFirst = CountDownLatch(1)
        val releaseSecond = CountDownLatch(1)
        val secondStarted = CompletableFuture<Unit>()
        val (first, second, rejected) = loop {
            Triple(queue.submit { check(releaseFirst.await(5, SECONDS)); 1 },
                queue.submit { secondStarted.complete(Unit); check(releaseSecond.await(5, SECONDS)); 2 },
                queue.submit { error("overflow must not run") })
        }
        assertTrue(rejected.cause() is RejectedExecutionException)
        assertEquals(listOf(true), loop { health.toList() })
        releaseFirst.countDown()
        assertEquals(1, first.toCompletionStage().toCompletableFuture().get(5, SECONDS))
        secondStarted.get(5, SECONDS)
        assertEquals(listOf(true), loop { health.toList() })
        releaseSecond.countDown()
        assertEquals(2, second.toCompletionStage().toCompletableFuture().get(5, SECONDS))
        assertEquals(listOf(true, false), loop { health.toList() })
    }

    @Test
    fun shutdownRejectsQueuedWorkAndWaitsForCurrentJob() = withQueue { queue, health ->
        val release = CountDownLatch(1)
        val (running, pending, drained) = loop {
            Triple(queue.submit { check(release.await(5, SECONDS)); "finished" },
                queue.submit { error("queued work ran during shutdown") }, queue.close())
        }
        assertTrue(pending.cause() is RejectedExecutionException)
        assertFalse(drained.isComplete)
        release.countDown()
        assertEquals("finished", running.toCompletionStage().toCompletableFuture().get(5, SECONDS))
        drained.toCompletionStage().toCompletableFuture().get(5, SECONDS)
        assertEquals(listOf(true), loop { health.toList() })
        val rejected = loop { queue.submit { error("closed") } }
        assertTrue(rejected.cause() is RejectedExecutionException)
    }

    private class Fixture(val vertx: Vertx) {
        private val context = vertx.orCreateContext
        fun <T> loop(action: () -> T): T {
            val result = CompletableFuture<T>()
            context.runOnContext {
                try { result.complete(action()) } catch (e: Throwable) { result.completeExceptionally(e) }
            }
            return result.get(5, SECONDS)
        }
    }

    private fun withQueue(test: Fixture.(AgentWorkQueue, List<Boolean>) -> Unit) {
        val vertx = Vertx.vertx()
        val worker = vertx.createSharedWorkerExecutor("test-queue", 1)
        try {
            val health = mutableListOf<Boolean>()
            Fixture(vertx).test(AgentWorkQueue(worker, maxPending = 1) { health.add(it) }, health)
        } finally {
            worker.close().toCompletionStage().toCompletableFuture().get(5, SECONDS)
            vertx.close().toCompletionStage().toCompletableFuture().get(5, SECONDS)
        }
    }
}
