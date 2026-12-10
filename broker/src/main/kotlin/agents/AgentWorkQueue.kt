package at.rocworks.agents

import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.WorkerExecutor
import java.util.concurrent.Callable
import java.util.concurrent.RejectedExecutionException

/** Owned by the agent's event loop. Only the running job is handed to the worker pool. */
internal class AgentWorkQueue(
    private val worker: WorkerExecutor,
    private val maxPending: Int = 16,
    private val onBusyChange: (Boolean) -> Unit
) {
    private class Job<T>(private val action: () -> T) {
        val result: Promise<T> = Promise.promise()

        fun start(worker: WorkerExecutor): Future<Void> {
            val execution = try {
                worker.executeBlocking(Callable(action))
            } catch (e: Exception) {
                Future.failedFuture(e)
            }
            return execution.transform { outcome ->
                result.handle(outcome)
                Future.succeededFuture()
            }
        }

        fun reject() = result.fail(RejectedExecutionException("Agent is stopping"))
    }

    private val pending = ArrayDeque<Job<*>>()
    private val drained = Promise.promise<Void>()
    private var running = false
    private var closed = false

    fun <T> submit(action: () -> T): Future<T> {
        if (closed) return Future.failedFuture(RejectedExecutionException("Agent is stopping"))
        if (running && pending.size >= maxPending) {
            return Future.failedFuture(RejectedExecutionException("Agent is busy: request queue is full"))
        }

        val job = Job(action)
        if (running) {
            pending.addLast(job)
        } else {
            running = true
            onBusyChange(true)
            run(job)
        }
        return job.result.future()
    }

    private fun run(job: Job<*>) {
        job.start(worker).onComplete {
            val next = pending.removeFirstOrNull()
            if (next != null) {
                run(next)
            } else {
                running = false
                if (closed) drained.tryComplete() else onBusyChange(false)
            }
        }
    }

    /** Reject jobs that have not started, then allow the current job to finish before teardown. */
    fun close(): Future<Void> {
        if (!closed) {
            closed = true
            while (pending.isNotEmpty()) pending.removeFirst().reject()
            if (!running) drained.tryComplete()
        }
        return drained.future()
    }
}
