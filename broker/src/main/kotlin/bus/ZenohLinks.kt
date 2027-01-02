package at.rocworks.bus

import io.vertx.core.json.JsonObject
import io.zenoh.Session
import io.zenoh.handlers.Callback
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.sample.Sample
import io.zenoh.sample.SampleKind
import java.util.concurrent.TimeUnit

/** Knows the nodes that the session of this broker is directly linked to: routers, peers and clients. */
internal class ZenohLinks(
    private val isClient: Boolean,
    private val clockMs: () -> Long = { TimeUnit.NANOSECONDS.toMillis(System.nanoTime()) }
) : ZenohSender.Link {
    /** Whether the node is a router, by its id. */
    private val nodes = mutableMapOf<String, Boolean>()
    private var changedAt = clockMs()
    /** Messages wait until then, because nobody would get them before. */
    @Volatile private var waitsUntil = Long.MAX_VALUE

    override val isUp: Boolean get() = clockMs() >= waitsUntil

    @Volatile
    override var hasNodes = false
        private set

    // Nobody knows how many nodes there are behind a router, and a client is always linked to one
    @Volatile
    override var isShared = isClient
        private set

    /**
     * Zenoh announces new and closed links in the admin space of the session. To query it there is not safe, as this
     * ends the process if the transport has a low latency. So the links that are open already come from the session,
     * which does not tell about clients and multicast. They have only a few milliseconds to connect before that,
     * see [ZenohSessionConfig].
     */
    fun observe(session: Session) {
        val info = session.info()
        session.declareSubscriber(KeyExpr.tryFrom("@/${info.zid()}/session/transport/*/*"), Callback<Sample> {
            val node = it.keyExpr.toString().substringAfterLast('/')
            if (it.kind == SampleKind.DELETE) remove(node)
            else add(node, isRouter = JsonObject(it.payload.toString()).getString("whatami") == "router")
        })
        info.routersZid().forEach { add(it.toString(), isRouter = true) }
        info.peersZid().forEach { add(it.toString(), isRouter = false) }
    }

    fun add(node: String, isRouter: Boolean) = change {
        nodes[node] = isRouter
        // Others that lost the connection at the same time also come back now, and need a moment to subscribe
        waitsUntil = minOf(waitsUntil, clockMs() + SETTLE_MS)
    }

    fun remove(node: String) = change { nodes.remove(node) }

    fun clear() = change { nodes.clear() }

    private fun change(action: () -> Unit) = synchronized(nodes) {
        action()
        changedAt = clockMs()
        hasNodes = nodes.isNotEmpty()
        if (!hasNodes) waitsUntil = Long.MAX_VALUE
        isShared = isClient || nodes.size > 1 || nodes.containsValue(true)
    }

    override fun onTimeout(links: Int, durationMs: Long) = synchronized(nodes) {
        // If a link has changed in the meantime, it is unknown which ones are left
        if (links >= nodes.size && clockMs() - changedAt > durationMs) waitsUntil = clockMs() + MAX_CLOSE_MS
    }

    private companion object {
        const val SETTLE_MS = 2_000L
        // Zenoh took up to 13 seconds in tests. Shorter than the time that messages wait for a connection
        const val MAX_CLOSE_MS = 20_000L
    }
}
