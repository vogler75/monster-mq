package at.rocworks.cluster

import io.vertx.core.json.JsonObject
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * The event bus delivers a replication event also to the node that sent it, and it can arrive there after
 * a newer change of this node. This keeps the number of the latest own change of each key until its event
 * is back, so that an outdated event can be ignored. Use [mark], [forget] and [isOutdated] only while the
 * entry of the key is locked, together with the change itself.
 */
internal class OwnChanges {
    private val origin = UUID.randomUUID().toString()
    private val counter = AtomicLong()
    private val latest = ConcurrentHashMap<String, Long>()

    fun next(): Long = counter.incrementAndGet()

    /** This node has changed the key and sends an event with this number. */
    fun mark(key: String, number: Long) {
        latest[key] = number
    }

    /** This node has changed the key without an event. */
    fun forget(key: String) {
        latest.remove(key)
    }

    fun forgetAll() = latest.clear()

    fun sign(event: JsonObject, number: Long): JsonObject = event.put("origin", origin).put("number", number)

    fun isOwn(event: JsonObject): Boolean = event.getString("origin") == origin

    fun isOutdated(event: JsonObject, key: String): Boolean = isOwn(event) && !latest.remove(key, event.getLong("number"))
}
