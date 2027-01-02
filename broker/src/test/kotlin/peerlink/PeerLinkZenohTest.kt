package at.rocworks.peerlink

import at.rocworks.Monster
import at.rocworks.bus.MessageBusZenoh
import at.rocworks.bus.MessageStamp
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.peerlink.config.NodeIdOrigin
import at.rocworks.peerlink.config.PeerConfig
import at.rocworks.peerlink.config.PeerLinkConfig
import at.rocworks.peerlink.config.PeerLinkEnv
import at.rocworks.peerlink.config.PeerLinkInterestConfig
import at.rocworks.peerlink.config.PeerLinkListenerConfig
import at.rocworks.peerlink.config.validatePeerLink
import at.rocworks.peerlink.wire.Batch
import at.rocworks.peerlink.wire.BatchHeader
import at.rocworks.peerlink.wire.Record
import at.rocworks.peerlink.wire.encodeRecord
import at.rocworks.peerlink.wire.recordSize
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.zenoh.Config
import io.zenoh.Session
import io.zenoh.Zenoh
import io.zenoh.bytes.ZBytes
import io.zenoh.keyexpr.KeyExpr
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito
import java.net.InetAddress
import java.net.ServerSocket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit

/** Brokers a and b are linked by PeerLink in both directions and by Zenoh, broker c only by Zenoh. */
class PeerLinkZenohTest {
    private val singleton = Monster::class.java.getDeclaredField("singleton").apply { isAccessible = true }
    private val previousMonster = singleton.get(null)
    private val vertx = Vertx.vertx()
    private val nodes = mutableListOf<Node>()
    private lateinit var router: Session
    private lateinit var endpoint: String

    private fun freePort() = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }

    /** The real message path of a broker; the stored messages are the ones that its clients and archives get. */
    private inner class Node(name: String, port: Int? = null, peer: PeerConfig? = null) {
        val applied = CopyOnWriteArrayList<BrokerMessage>()
        val bus = MessageBusZenoh("zenoh-$name", JsonObject().put("Mode", "client").put("Connect", JsonArray().add(endpoint))) { emptyList() }
        private val messageHandler: MessageHandler = Mockito.mock(MessageHandler::class.java) { call ->
            when (call.method.name) {
                "saveMessage" -> { applied.add(call.getArgument(0)); Future.succeededFuture<Void>() }
                "getRetainedStore" -> TestMessageStore()
                else -> Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }
        val sessions = SessionHandler(Mockito.mock(ISessionStoreAsync::class.java), Mockito.mock(IQueueStoreAsync::class.java), bus, messageHandler, false)
        var peerLink: PeerLinkManager? = null

        init {
            sessions.init(vertx, vertx.orCreateContext)
            bus.subscribeToMessageBus(sessions::receiveFromExternalBus)
            vertx.deployVerticle(bus).toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
            if (peer != null) {
                val config = PeerLinkConfig(
                    enabled = true, allowUnauthenticatedPeers = true,
                    listener = PeerLinkListenerConfig(address = "127.0.0.1", port = port!!, allowedNetworks = listOf("127.0.0.1/32"), allowPlaintext = true),
                    peers = listOf(peer),
                    // The nodes have no subscriptions that would announce an interest
                    interest = PeerLinkInterestConfig(enabled = false)
                )
                val setup = validatePeerLink(config, PeerLinkEnv(nodeID = name, nodeIDOrigin = NodeIdOrigin.CONFIG, hostname = name))
                peerLink = PeerLinkManager(config, setup, sessions, messageHandler, bus)
            }
            nodes.add(this)
        }

        fun publish(vararg topics: String, clientId: String = "client") = topics.forEach {
            sessions.publishMessage(BrokerMessage(topicName = it, payload = "v".toByteArray(), qosLevel = 1, isRetain = false, clientId = clientId))
        }

        fun topics() = applied.map { it.topicName }.filterNot { it == PROBE }
        fun pulled() = peerLink!!.pullers.values.sumOf { it.injector.injected.sum() + it.injector.zenohDupSkipped.sum() }
        fun skipped() = peerLink!!.pullers.values.sumOf { it.injector.zenohDupSkipped.sum() }
    }

    @Before
    fun setUp() {
        singleton.set(null, Mockito.mock(Monster::class.java)) // Not clustered
        endpoint = "tcp/127.0.0.1:${freePort()}"
        router = Zenoh.open(Config.fromJson(JsonObject().put("mode", "router")
            .put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))
            .put("scouting", JsonObject().put("multicast", JsonObject().put("enabled", false))).encode()))
    }

    @After
    fun tearDown() {
        nodes.forEach { it.peerLink?.stop(0) }
        vertx.close().toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
        router.close()
        singleton.set(null, previousMonster)
    }

    private fun await(what: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
        while (!condition()) {
            assertTrue("Timeout waiting for $what", System.nanoTime() < deadline)
            Thread.sleep(20)
        }
    }

    private fun startNodes(): List<Node> {
        val (portA, portB) = freePort() to freePort()
        val a = Node("a", portA, PeerConfig(nodeID = "b", address = "127.0.0.1:$portB", serve = true))
        val b = Node("b", portB, PeerConfig(nodeID = "a", address = "127.0.0.1:$portA", serve = true))
        val c = Node("c")
        await("the Zenoh subscriptions") {
            router.put(KeyExpr.tryFrom("monstermq/mqtt/$PROBE"), ZBytes.from(""))
            listOf(a, b, c).all { node -> node.applied.any { it.topicName == PROBE } }
        }
        return listOf(a, b, c)
    }

    private fun startPeerLink(vararg nodes: Node) {
        nodes.forEach { it.peerLink!!.start() }
        await("the PeerLink sessions") { nodes.all { node -> node.peerLink!!.pullers.values.all { it.state.get() == STATE_STREAMING } } }
    }

    /** Waits until every node has all topics, and then a little longer for copies that should not come. */
    private fun assertEveryNodeGetsOnce(topics: List<String>, nodes: List<Node>) {
        await("the messages") { nodes.all { it.topics().containsAll(topics) } }
        Thread.sleep(1_000)
        nodes.forEachIndexed { index, node -> assertEquals("node $index", topics.sorted(), node.topics().sorted()) }
    }

    @Test
    fun `every broker gets each message once although two links connect them`() {
        val (a, b, c) = startNodes()
        startPeerLink(a, b)

        val topics = listOf(a, b, c).mapIndexed { index, node -> (1..50).map { "from/$index/$it" }.also { node.publish(*it.toTypedArray()) } }.flatten()
        assertEveryNodeGetsOnce(topics, listOf(a, b, c))

        // PeerLink has carried at least the messages that the other broker has published
        listOf(a, b).forEach { assertTrue("${it.pulled()} records", it.pulled() >= 50) }
    }

    @Test
    fun `equal messages of one client are all delivered`() {
        val (a, b, c) = startNodes()
        startPeerLink(a, b)
        val topics = List(200) { "same" }
        a.publish(*topics.toTypedArray())
        await("the messages") { listOf(b, c).all { it.topics().size >= topics.size } }
        Thread.sleep(1_000)
        assertEquals(listOf(200, 200, 200), listOf(a, b, c).map { it.topics().size })
    }

    @Test
    fun `messages that arrive through PeerLink first are delivered once`() {
        val (a, b, c) = startNodes()
        // Without its own Zenoh connection, a reaches the others only through PeerLink
        vertx.undeploy(a.bus.deploymentID()).toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
        startPeerLink(a, b)
        a.publish("x")
        await("the replica") { b.topics() == listOf("x") && c.topics() == listOf("x") }

        // The direct copy, late
        val original = a.applied.last()
        b.sessions.receiveFromExternalBusIfNew(original, b)
        assertEquals(listOf("x"), b.topics())
        assertEquals("a", c.applied.last().peerSource)
        // A copy that comes back to the publisher is dropped, even if its cache does not know it
        a.sessions.receiveFromExternalBus(c.applied.last())
        assertEquals(listOf("x"), a.topics())
    }

    private fun SessionHandler.receiveFromExternalBusIfNew(message: BrokerMessage, node: Node) {
        if (node.bus.rememberMessageUuid(MessageStamp.linkId(message))) receiveFromExternalBus(message)
    }

    @Test
    fun `a message of a native application is delivered once`() {
        val (a, b, c) = startNodes()
        startPeerLink(a, b)
        // Two equal puts are two messages
        repeat(2) { router.put(KeyExpr.tryFrom("monstermq/mqtt/native"), ZBytes.from("v")) }
        assertEveryNodeGetsOnce(listOf("native", "native"), listOf(a, b, c))
    }

    @Test
    fun `only stamps of a Core broker identify a message`() {
        val (_, b) = startNodes()
        val injector = b.peerLink!!.pullers.values.single().injector
        fun apply(publishNs: Long, offset: Long, sourceHasStamps: Boolean) {
            val record = Record(topic = "t", clientID = "c", publishWallNs = publishNs, payload = "v".toByteArray())
            val buffer = ByteArray(recordSize(record)).also { encodeRecord(it, record) }
            injector.applyBatch(ApplyContext(epoch = 7, sourceHasStamps = sourceHasStamps),
                BatchIn(Batch(BatchHeader(baseOffset = offset, count = 1, recordsBytes = buffer.size), buffer), System.currentTimeMillis()))
        }
        val ms = System.currentTimeMillis() * 1_000_000
        // Edge with a coarse clock, and a Core broker of an earlier version
        repeat(2) { apply(ms + 100, 1L + it, sourceHasStamps = false) }
        repeat(2) { apply(ms, 3L + it, sourceHasStamps = true) }
        assertEquals(4, b.topics().size)
        assertEquals(listOf(null, null, null, null), b.applied.filter { it.topicName == "t" }.map { it.stamp })
        repeat(2) { apply(ms + 100, 5L + it, sourceHasStamps = true) }
        assertEquals(5, b.topics().size)
        assertEquals(1, b.skipped())
    }

    private companion object {
        const val PROBE = "test-probe"
    }
}
