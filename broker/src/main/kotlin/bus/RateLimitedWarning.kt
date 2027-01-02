package at.rocworks.bus

import java.util.concurrent.TimeUnit
import java.util.logging.Logger

/** Logs the first warning of a kind at once and then at most one per interval, with the number of skipped ones. */
internal class RateLimitedWarning(
    private val logger: Logger,
    private val intervalMs: Long = 10_000L,
    private val clockMs: () -> Long = { TimeUnit.NANOSECONDS.toMillis(System.nanoTime()) }
) {
    private var lastLogged: Long? = null
    private var skipped = 0L

    fun warn(message: () -> String) {
        val suffix = synchronized(this) {
            val now = clockMs()
            val last = lastLogged
            if (last != null && now - last < intervalMs) {
                skipped++
                return
            }
            lastLogged = now
            val count = skipped
            skipped = 0
            if (count > 0) " ($count similar warnings skipped)" else ""
        }
        logger.warning(message() + suffix)
    }
}
