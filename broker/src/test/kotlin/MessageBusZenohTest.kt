package at.rocworks

import at.rocworks.bus.MessageBusZenoh
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.ArchiveGroup
import at.rocworks.handlers.MessageHandler
import at.rocworks.stores.MessageArchiveType
import at.rocworks.stores.MessageStoreMemory
import at.rocworks.stores.MessageStoreType
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.zenoh.Config
import io.zenoh.Session
import io.zenoh.Zenoh
import io.zenoh.bytes.ZBytes
import io.zenoh.handlers.Callback
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.sample.Sample
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.net.InetAddress
import java.net.ServerSocket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger

/**
 * Runs the bridge against a real Zenoh router in the same process. Everything stays on the loopback interface:
 * the router has multicast scouting disabled, and the bridges are clients with an explicit endpoint.
 */
class MessageBusZenohTest {
    private lateinit var vertx: Vertx
    private lateinit var router: Session
    private lateinit var endpoint: String

    private class Bridge(val bus: MessageBusZenoh, private val all: List<BrokerMessage>) {
        val received: List<BrokerMessage> get() = all.filterNot { it.topicName.endsWith(PROBE) }
        val topics: List<String> get() = received.map { it.topicName }
        fun sawProbe() = all.any { it.topicName.endsWith(PROBE) }
    }

    @Before
    fun setUp() {
        val port = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }
        endpoint = "tcp/127.0.0.1:$port"
        router = Zenoh.open(Config.fromJson(JsonObject()
            .put("mode", "router")
            .put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))
            .put("scouting", JsonObject().put("multicast", JsonObject().put("enabled", false)))
            .encode()))
        vertx = Vertx.vertx()
    }

    @After
    fun tearDown() {
        // Undeploys the bridges, which closes their sessions
        vertx.close().toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
        router.close()
    }

    /** Starts a bridge and waits until a put to [probeKey], which must match its last Allow filter, arrives. */
    private fun startBridge(
        name: String,
        probeKey: String?,
        remotePrefix: String = "r",
        localPrefix: String = "",
        allow: List<String> = listOf("#"),
        deny: List<String> = emptyList()
    ): Bridge {
        val bus = MessageBusZenoh(name, JsonObject()
            .put("Mode", "client")
            .put("Connect", JsonArray().add(endpoint))
            .put("RemotePrefix", remotePrefix)
            .put("LocalPrefix", localPrefix)
            .put("Allow", JsonArray(allow))
            .put("Deny", JsonArray(deny)))
        val messages = CopyOnWriteArrayList<BrokerMessage>()
        bus.subscribeToMessageBus { messages.add(it) }
        vertx.deployVerticle(bus).toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
        val bridge = Bridge(bus, messages)
        if (probeKey != null) {
            await("subscription of $name") {
                put(probeKey, "")
                bridge.sawProbe()
            }
        }
        return bridge
    }

    private fun put(key: String, payload: String) = router.put(KeyExpr.tryFrom(key), ZBytes.from(payload))

    private fun message(topic: String, payload: String = "v") = BrokerMessage(
        topicName = topic, payload = payload.toByteArray(), qosLevel = 0, isRetain = false, clientId = "test"
    )

    private fun await(what: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (!condition()) {
            assertTrue("Timeout waiting for $what", System.nanoTime() < deadline)
            Thread.sleep(20)
        }
    }

    private fun captureWarnings(block: (List<String>) -> Unit) {
        val warnings = CopyOnWriteArrayList<String>()
        val handler = object : Handler() {
            override fun publish(record: LogRecord) { warnings.add(record.message) }
            override fun flush() {}
            override fun close() {}
        }
        val logger: Logger = Utils.getLogger(MessageBusZenoh::class.java)
        logger.addHandler(handler)
        try {
            block(warnings)
        } finally {
            logger.removeHandler(handler)
        }
    }

    @Test
    fun `samples with wildcards in the key are rejected`() {
        val bridge = startBridge("a", "r/$PROBE")
        captureWarnings { warnings ->
            listOf("r/a/*", "r/a/**", "r/p/+/q", "r/a/b$*", "r/ok").forEach { put(it, "v") }
            await("the valid sample") { "ok" in bridge.topics }
            assertEquals(listOf("ok"), bridge.topics)
            assertEquals(1, warnings.count { it.contains("Rejected Zenoh sample") })
        }
    }

    @Test
    fun `topics outside the local prefix are not exported`() {
        val keys = CopyOnWriteArrayList<String>()
        router.declareSubscriber(KeyExpr.tryFrom("**"), Callback<Sample> { keys.add(it.keyExpr.toString()) })
        val bridge = startBridge("a", null, localPrefix = "data/zen")

        listOf("data/zenoh/secret", "data/zen/x", "data/zen").forEach { bridge.bus.publishMessageToBus(message(it)) }

        await("the exported topics") { "r" in keys }
        assertEquals(listOf("r/x", "r"), keys)
    }

    @Test
    fun `allow filters above the local prefix receive messages`() {
        captureWarnings { warnings ->
            val bridge = startBridge("a", "r/$PROBE", localPrefix = "data/zenoh", allow = listOf("other/#", "data/#"))
            put("r/x/y", "v")
            await("the sample") { bridge.received.isNotEmpty() }
            assertEquals(listOf("data/zenoh/x/y"), bridge.topics)
            assertEquals(1, warnings.count { it.contains("[other/#]") })
        }
    }

    @Test
    fun `every mqtt topic arrives unchanged on another broker`() {
        val topics = listOf(
            "plain/x", "/lead/x", "trail/x/", "dbl//x", "/", "q?x/y", "price$/x", "star*/y", "star/*", "**",
            "@meta/x", "100%/%24/%00", "\uD83D\uDE00/\u00e4 b", "\$SYS/x", "end"
        )
        val allow = listOf("#", "\$SYS/#")
        val sender = startBridge("a", null, allow = allow)
        val receiver = startBridge("b", "r/$PROBE", allow = allow)

        topics.forEach { sender.bus.publishMessageToBus(message(it)) }

        await("the last topic") { "end" in receiver.topics }
        assertEquals(topics, receiver.topics)
    }

    @Test
    fun `a filter for a special topic receives it`() {
        val allow = listOf("/lead/#", "price$/+")
        val sender = startBridge("a", null, allow = allow)
        val receiver = startBridge("b", "r/price%24/$PROBE", allow = allow)

        listOf("/lead/x", "lead/x", "price$/x").forEach { sender.bus.publishMessageToBus(message(it)) }

        await("the last topic") { "price$/x" in receiver.topics }
        assertEquals(listOf("/lead/x", "price$/x"), receiver.topics)
    }

    @Test
    fun `native keys that look encoded do not break the bridge`() {
        val bridge = startBridge("a", "r/$PROBE")
        val keys = listOf("50%", "%zz/%", "%F0%80%80%80", "a%00b", "end")
        keys.forEach { put("r/$it", "v") }
        await("the last sample") { "end" in bridge.topics }
        assertEquals(keys, bridge.topics)
    }

    @Test
    fun `overlapping allow filters deliver each native sample once`() {
        val bridge = startBridge("a", "r/a/b/$PROBE", allow = listOf("a/+/x", "+/b/x", "a/b/#"))

        // Two separate puts of the same value are two messages
        put("r/a/b/x", "same")
        put("r/a/b/x", "same")
        put("r/a/c/x", "first filter only")
        put("r/z/b/x", "second filter only")
        put("r/a/b/end", "last filter only")

        await("the last sample") { "a/b/end" in bridge.topics }
        assertEquals(listOf("a/b/x", "a/b/x", "a/c/x", "z/b/x", "a/b/end"), bridge.topics)
    }

    @Test
    fun `a topic starting with $ is delivered once although a wildcard subscription sees it too`() {
        val bridge = startBridge("a", "r/%24a/$PROBE", allow = listOf("+/x", "\$a/#"))

        put("r/%24a/x", "v")
        put("r/%24a/end", "v")

        await("the last sample") { "\$a/end" in bridge.topics }
        assertEquals(listOf("\$a/x", "\$a/end"), bridge.topics)
    }

    @Test
    fun `a native delete clears the retained message and the last value`() {
        val retainedStore = MessageStoreMemory("Retained")
        val lastValueStore = MessageStoreMemory("Lastval")
        val group = ArchiveGroup("Default", listOf("#"), false, MessageStoreType.MEMORY, MessageArchiveType.NONE, databaseConfig = JsonObject())
        ArchiveGroup::class.java.getDeclaredField("lastValStore").apply { isAccessible = true }.set(group, lastValueStore)
        val handler = MessageHandler(retainedStore, listOf(group))
        vertx.deployVerticle(handler).toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
        handler.registerArchiveGroup(group)

        handler.saveMessage(BrokerMessage(topicName = "plant/x", payload = "1".toByteArray(), qosLevel = 0, isRetain = true, clientId = "test"))
        await("the retained message") { retainedStore["plant/x"] != null }
        assertNotNull(lastValueStore["plant/x"])

        val bridge = startBridge("a", "r/$PROBE")
        router.delete(KeyExpr.tryFrom("r/plant/x"))
        await("the delete") { bridge.received.isNotEmpty() }

        val delete = bridge.received.single()
        assertEquals("plant/x", delete.topicName)
        assertTrue(delete.isRetain)
        assertArrayEquals(ByteArray(0), delete.payload)

        handler.saveMessage(delete)
        await("the removal of the retained message") { retainedStore["plant/x"] == null }
        assertNull(lastValueStore["plant/x"])
    }

    @Test
    fun `remembering a message takes the same time with a full cache`() {
        val bus = MessageBusZenoh("a", JsonObject().put("RemotePrefix", "r"))
        repeat(100_000) { bus.rememberMessageUuid("old-$it") }

        val start = System.nanoTime()
        repeat(20_000) { assertTrue(bus.rememberMessageUuid("new-$it")) }
        val ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)

        // Milliseconds are normal; a scan of the cache for every message needs several seconds
        assertTrue("20,000 messages took $ms ms", ms < 1_000)
        assertFalse(bus.rememberMessageUuid("new-0"))
    }

    private companion object {
        const val PROBE = "test-probe"
    }
}
