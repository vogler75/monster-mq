package at.rocworks.bus

import org.junit.Assert.assertEquals
import org.junit.Test
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger

class RateLimitedWarningTest {
    @Test
    fun `only one warning per interval is logged with the number of skipped ones`() {
        val lines = mutableListOf<String>()
        val logger = Logger.getAnonymousLogger().apply {
            useParentHandlers = false
            addHandler(object : Handler() {
                override fun publish(record: LogRecord) { lines.add(record.message) }
                override fun flush() {}
                override fun close() {}
            })
        }
        var now = 0L
        val warning = RateLimitedWarning(logger, intervalMs = 1_000) { now }

        repeat(4) { warning.warn { "first $it" } }
        now = 1_000
        warning.warn { "second" }
        now = 2_000
        warning.warn { "third" }

        assertEquals(listOf("first 0", "second (3 similar warnings skipped)", "third"), lines)
    }
}
