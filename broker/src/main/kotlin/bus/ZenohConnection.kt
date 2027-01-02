package at.rocworks.bus

import io.vertx.core.Future
import io.vertx.core.Promise
import io.zenoh.Session
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlin.concurrent.thread

/**
 * Keeps one Zenoh session open. Until the first success it tries again with increasing delays; after that Zenoh
 * itself reconnects an open session, and this class only observes and logs the state.
 *
 * @param open opens a new session and may block
 * @param reason describes an error without secrets
 * @param setUp declares everything on a new session and returns what has to be stopped before the session is closed
 * @param retry whether further attempts follow after the first one has failed
 */
internal class ZenohConnection(
    private val description: String,
    private val open: () -> Session,
    private val setUp: (Session) -> AutoCloseable,
    private val reason: (Throwable) -> String,
    private val links: ZenohLinks,
    private val logger: Logger,
    private val retry: Boolean = true,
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

    private var isConnected = false

    /** Returns the result of the first attempt. */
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
                    links.observe(opened)
                    resources = setUp(opened)
                } catch (error: Throwable) {
                    opened.close()
                    throw error
                }
                session = opened
                isConnected = links.hasNodes
            }
            logger.info("Zenoh session opened $description" + if (isConnected) "" else ", no other Zenoh node found yet")
            executor.scheduleWithFixedDelay(::observe, OBSERVE_MS, OBSERVE_MS, TimeUnit.MILLISECONDS)
            firstAttempt.tryComplete()
        } catch (error: Throwable) {
            synchronized(lock) {
                if (!isClosed && retry) {
                    retryWarning.warn { "Unable to open the Zenoh session $description, trying again in the background: ${reason(error)}" }
                    executor.schedule(::connect, nextDelayMs, TimeUnit.MILLISECONDS)
                    nextDelayMs = (nextDelayMs * 2).coerceAtMost(maxDelayMs)
                }
            }
            firstAttempt.tryFail(error)
        }
    }

    private fun observe() {
        if (links.hasNodes == isConnected) return
        isConnected = !isConnected
        if (isConnected) logger.info("Zenoh is connected to another node")
        else logger.warning("Zenoh has lost the connection to all other nodes. Messages wait for it for up to 30 seconds")
    }

    /** Does not wait for an attempt that is still running. Its session is closed as soon as it opens. */
    fun close() {
        val opened = synchronized(lock) {
            isClosed = true
            executor.shutdownNow()
            firstAttempt.tryFail("The broker is shutting down")
            links.clear()
            session.also { session = null }
        }
        resources?.close()
        resources = null
        // Zenoh waits for up to 10 seconds if another node does not answer a connection attempt
        if (opened != null) thread(isDaemon = true, name = "zenoh-close") { opened.close() }.join(MAX_CLOSE_MS)
    }

    private companion object {
        const val OBSERVE_MS = 1_000L
        const val MAX_CLOSE_MS = 3_000L
    }
}
