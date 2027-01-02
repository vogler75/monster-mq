package at.rocworks.bus

import io.vertx.core.Future
import io.vertx.core.Promise
import io.zenoh.Session
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.logging.Logger

/**
 * Keeps one Zenoh session open. Until the first success it tries again with increasing delays; after that Zenoh
 * itself reconnects an open session, and this class only observes and logs the state.
 *
 * @param open opens a new session and may block
 * @param reason describes an error without secrets
 * @param setUp declares everything on a new session and returns what has to be stopped before the session is closed
 */
internal class ZenohConnection(
    private val description: String,
    private val open: () -> Session,
    private val setUp: (Session) -> AutoCloseable,
    private val reason: (Throwable) -> String,
    private val logger: Logger,
    private val firstDelayMs: Long = 1_000,
    private val maxDelayMs: Long = 60_000
) {
    private val executor = Executors.newSingleThreadScheduledExecutor { Thread(it, "zenoh-connection").apply { isDaemon = true } }
    private val firstAttempt = Promise.promise<Void>()
    private val retryWarning = RateLimitedWarning(logger, intervalMs = 600_000)
    private val lock = Any()
    private var isClosed = false
    private var resources: AutoCloseable? = null
    private var nextDelayMs = firstDelayMs

    @Volatile
    var session: Session? = null
        private set

    /** Whether the session has a link to a router or peer. Updated every second. */
    @Volatile
    var isLinked = false
        private set

    /** Returns the result of the first attempt. After a failure the next attempts follow until [close]. */
    fun start(): Future<Void> {
        executor.execute(::connect)
        return firstAttempt.future()
    }

    private fun connect() {
        try {
            val opened = open()
            // The lock makes sure that a session that opens while the broker stops is closed too
            synchronized(lock) {
                if (isClosed) {
                    opened.close()
                    return
                }
                try {
                    resources = setUp(opened)
                } catch (error: Throwable) {
                    opened.close()
                    throw error
                }
                session = opened
                isLinked = hasLink(opened)
            }
            logger.info("Zenoh session opened $description" + if (isLinked) "" else ", no other Zenoh node found yet")
            executor.scheduleWithFixedDelay(::observe, OBSERVE_MS, OBSERVE_MS, TimeUnit.MILLISECONDS)
            firstAttempt.tryComplete()
        } catch (error: Throwable) {
            synchronized(lock) {
                if (!isClosed) {
                    retryWarning.warn { "Unable to open the Zenoh session $description, trying again in the background: ${reason(error)}" }
                    executor.schedule(::connect, nextDelayMs, TimeUnit.MILLISECONDS)
                    nextDelayMs = (nextDelayMs * 2).coerceAtMost(maxDelayMs)
                }
            }
            firstAttempt.tryFail(error)
        }
    }

    private fun observe() {
        try {
            val linked = synchronized(lock) { hasLink(session ?: return) }
            if (linked == isLinked) return
            isLinked = linked
            if (linked) logger.info("Zenoh is connected to another node again")
            else logger.warning("Zenoh has lost the connection to all other nodes. Messages are not federated until it is back")
        } catch (error: Exception) {
            logger.fine { "Unable to read the state of the Zenoh session: ${reason(error)}" }
        }
    }

    private fun hasLink(session: Session): Boolean = session.info().run { routersZid().isNotEmpty() || peersZid().isNotEmpty() }

    /** Does not wait for an attempt that is still running. Its session is closed as soon as it opens. */
    fun close() {
        val opened = synchronized(lock) {
            isClosed = true
            executor.shutdownNow()
            firstAttempt.tryFail("The broker is shutting down")
            isLinked = false
            session.also { session = null }
        }
        resources?.close()
        resources = null
        opened?.close()
    }

    private companion object {
        const val OBSERVE_MS = 1_000L
    }
}
