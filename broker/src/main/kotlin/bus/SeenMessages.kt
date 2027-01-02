package at.rocworks.bus

import java.util.concurrent.TimeUnit

/**
 * Remembers message ids for [ttlMs] after they were first seen, at most [maxSize] of them.
 * The default clock is monotonic, so a change of the system time neither keeps nor drops entries.
 */
internal class SeenMessages<T : Any>(
    private val maxSize: Int,
    private val ttlMs: Long,
    private val clockMs: () -> Long = { TimeUnit.NANOSECONDS.toMillis(System.nanoTime()) }
) {
    // A duplicate does not change its entry, so insertion order is also the order of expiry
    private val seen = LinkedHashMap<T, Long>()

    @Synchronized
    operator fun contains(id: T): Boolean {
        removeExpired()
        return id in seen
    }

    /** Returns false if [id] is already known. */
    @Synchronized
    fun add(id: T): Boolean {
        removeExpired()
        if (seen.putIfAbsent(id, clockMs()) != null) return false
        if (seen.size > maxSize) seen.remove(seen.keys.first())
        return true
    }

    private fun removeExpired() {
        val now = clockMs()
        val oldest = seen.values.iterator()
        while (oldest.hasNext() && now - oldest.next() > ttlMs) oldest.remove()
    }
}
