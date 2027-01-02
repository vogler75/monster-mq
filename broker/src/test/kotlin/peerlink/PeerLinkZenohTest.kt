package at.rocworks.peerlink

import at.rocworks.Monster
import at.rocworks.TcpLink
import at.rocworks.bus.MessageBusZenoh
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
import at.rocworks.peerlink.wire.RecordView
import at.rocworks.peerlink.wire.decodeRecord
import at.rocworks.peerlink.wire.encodeRecord
import at.rocworks.peerlink.wire.recordSize
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import at.rocworks.stores.MessageStoreMemory
import at.rocworks.virtualtrees.VirtualTopicTreeManager
import at.rocworks.virtualtrees.VtBinding
import at.rocworks.virtualtrees.VtNode
import at.rocworks.virtualtrees.VtTree
import io.vertx.core.Context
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
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito
import java.net.InetAddress
import java.net.ServerSocket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

/** Brokers a and b are linked by PeerLink in both directions and by Zenoh, broker c only by Zenoh. */
class PeerLinkZenohTest {
    private val singleton = Monster::class.java.getDeclaredField("singleton").apply { isAccessible = true }
    private val previousMonster = singleton.get(null)
    private val vertx = Vertx.vertx()
    private val nodes = mutableListOf<Node>()
    private val closeables = mutableListOf<AutoCloseable>()
    private lateinit var router: Session
    private lateinit var endpoint: String

    private fun freePort() = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }

    private fun <T> Future<T>.join(): T = toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)

    /** The real message path of a broker; the stored messages are the ones that its clients and archives get. */
    private inner class Node(
        name: String, port: Int? = null, vararg peers: PeerConfig, zenoh: JsonObject = JsonObject(),
        isConnected: Boolean = true, isSubscribed: Boolean = true, usesInterest: Boolean = false
    ) {
        val applied = CopyOnWriteArrayList<BrokerMessage>()
        val retained = MessageStoreMemory("Retained")
        @Volatile var beforeSave: (BrokerMessage) -> Unit = {}
        val bus = MessageBusZenoh("zenoh-$name", JsonObject().put("Mode", "client").put("Connect", JsonArray().add(endpoint))
            .put("Config", JsonObject().put("scouting", OFFLINE)).mergeIn(zenoh)) { emptyList() }
        private val messageHandler: MessageHandler = Mockito.mock(MessageHandler::class.java) { call ->
            when (call.method.name) {
                "saveMessage" -> { save(call.getArgument(0)); Future.succeededFuture<Void>() }
                "getRetainedStore" -> retained
                else -> Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }
        val sessions = SessionHandler(Mockito.mock(ISessionStoreAsync::class.java), Mockito.mock(IQueueStoreAsync::class.java), bus, messageHandler, false)
        var peerLink: PeerLinkManager? = null

        init {
            sessions.init(vertx, vertx.orCreateContext)
            if (isSubscribed) subscribe()
            if (isConnected) vertx.deployVerticle(bus).join()
            if (peers.isNotEmpty()) {
                val config = PeerLinkConfig(
                    enabled = true, allowUnauthenticatedPeers = true,
                    listener = PeerLinkListenerConfig(address = "127.0.0.1", port = port!!, allowedNetworks = listOf("127.0.0.1/32"), allowPlaintext = true),
                    peers = peers.toList(),
                    // The nodes have no subscriptions that would announce an interest
                    interest = PeerLinkInterestConfig(enabled = usesInterest)
                )
                val setup = validatePeerLink(config, PeerLinkEnv(nodeID = name, nodeIDOrigin = NodeIdOrigin.CONFIG, hostname = name))
                peerLink = PeerLinkManager(config, setup, sessions, messageHandler, bus)
            }
            nodes.add(this)
        }

        fun subscribe() = bus.subscribeToMessageBus(sessions::receiveFromExternalBus)

        private fun save(message: BrokerMessage) {
            beforeSave(message)
            applied.add(message)
            if (!message.isRetain) return
            if (message.payload.isEmpty()) retained.delAll(listOf(message.topicName)) else retained.addAll(listOf(message))
        }

        fun publish(vararg topics: String, clientId: String = "client") = topics.forEach {
            sessions.publishMessage(BrokerMessage(topicName = it, payload = "v".toByteArray(), qosLevel = 1, isRetain = false, clientId = clientId))
        }

        fun retain(topic: String, payload: String, clientId: String = "client", isWill: Boolean = false) = sessions.publishMessage(
            BrokerMessage(topicName = topic, payload = payload.toByteArray(), qosLevel = 1, isRetain = true, clientId = clientId, isWill = isWill)
        )

        fun connect(clientId: String) {
            val status = SessionHandler::class.java.getDeclaredField("clientStatus").apply { isAccessible = true }
            @Suppress("UNCHECKED_CAST")
            (status.get(sessions) as MutableMap<String, SessionHandler.ClientStatus>)[clientId] = SessionHandler.ClientStatus.ONLINE
            peerLink!!.recordSessionEstablished(clientId)
        }

        fun topics() = applied.map { it.topicName }.filterNot { it == PROBE }
        fun payloads(topic: String) = applied.filter { it.topicName == topic }.map { String(it.payload) }
        fun retained(topic: String) = retained[topic]?.let { String(it.payload) }

        val puller get() = peerLink!!.pullers.values.first()
        fun pulled() = puller.injector.run { injected.sum() + zenohDupSkipped.sum() }
        fun isStreaming() = peerLink!!.pullers.values.all { it.state.get() == STATE_STREAMING }
        val log get() = peerLink!!.log
    }

    private fun peer(name: String, port: Int) = PeerConfig(nodeID = name, address = "127.0.0.1:$port", serve = true)

    private fun openRouter(endpoint: String): Session = Zenoh.open(Config.fromJson(JsonObject().put("mode", "router")
        .put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))
        .put("scouting", OFFLINE).encode())).also(closeables::add)

    @Before
    fun setUp() {
        singleton.set(null, Mockito.mock(Monster::class.java)) // Not clustered
        endpoint = "tcp/127.0.0.1:${freePort()}"
        router = openRouter(endpoint)
    }

    @After
    fun tearDown() {
        nodes.forEach { it.peerLink?.stop(0) }
        vertx.close().join()
        closeables.forEach { it.close() }
        singleton.set(null, previousMonster)
    }

    private fun await(what: String, seconds: Long = 20, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds)
        while (!condition()) {
            assertTrue("Timeout waiting for $what", System.nanoTime() < deadline)
            Thread.sleep(20)
        }
    }

    private fun awaitZenoh(vararg nodes: Node, router: Session = this.router) {
        val before = nodes.map { it.payloads(PROBE).size }
        await("the Zenoh subscriptions") {
            router.put(KeyExpr.tryFrom("monstermq/mqtt/$PROBE"), ZBytes.from(""))
            nodes.indices.all { nodes[it].payloads(PROBE).size > before[it] }
        }
    }

    private fun startNodes(): List<Node> {
        val (portA, portB) = freePort() to freePort()
        val a = Node("a", portA, peer("b", portB))
        val b = Node("b", portB, peer("a", portA))
        val c = Node("c")
        awaitZenoh(a, b, c)
        return listOf(a, b, c)
    }

    private fun startPeerLink(vararg nodes: Node) {
        nodes.forEach { it.peerLink!!.start() }
        await("the PeerLink sessions") { nodes.all { it.isStreaming() } }
    }

    /** Waits until [consumer] has read everything that [source] has in its PeerLink log. */
    private fun awaitReplay(consumer: Node, source: Node) =
        await("the replay") { consumer.isStreaming() && consumer.puller.appliedNext.get() >= source.log.getLEO() }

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
        vertx.undeploy(a.bus.deploymentID()).join()
        startPeerLink(a, b)
        a.publish("x")
        await("the replica") { b.topics() == listOf("x") && c.topics() == listOf("x") }

        // The direct copy, late
        b.sessions.receiveFromExternalBus(a.applied.last())
        assertEquals(listOf("x"), b.topics())
        assertEquals("a", c.applied.last().peerSource)
        // A copy that comes back to the publisher is dropped, even if its cache does not know it
        a.sessions.receiveFromExternalBus(c.applied.last())
        assertEquals(listOf("x"), a.topics())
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
    fun `records of brokers without Zenoh are recognized by their position in the log`() {
        val (_, b, c) = startNodes()
        fun apply(epoch: Long, offset: Long) {
            val record = Record(topic = "t", clientID = "c", publishWallNs = System.currentTimeMillis() * 1_000_000, payload = "v".toByteArray())
            val buffer = ByteArray(recordSize(record)).also { encodeRecord(it, record) }
            b.puller.injector.applyBatch(ApplyContext(epoch = epoch),
                BatchIn(Batch(BatchHeader(baseOffset = offset, count = 1, recordsBytes = buffer.size), buffer), System.currentTimeMillis()))
        }
        apply(epoch = 7, offset = 1)
        apply(epoch = 7, offset = 2)
        // The source has started again
        apply(epoch = 8, offset = 1)
        await("the forwarded messages") { c.topics().size == 3 }
        assertEquals(3, b.topics().size)

        // Another broker has pulled the same record and forwards it
        b.sessions.receiveFromExternalBus(c.applied.last())
        assertEquals(3, b.topics().size)
    }

    @Test
    fun `the rules for replicas depend on the publisher and not on the faster link`() {
        val (a, b, c) = startNodes()
        fun BrokerMessage.replicaOf() = peer?.sourceNode
        // Only through Zenoh
        a.publish("first/0")
        c.publish("first/2")
        await("the messages") { b.topics().size == 2 }

        startPeerLink(a, b)
        val topics = listOf(a, b, c).mapIndexed { index, node -> (1..50).map { "from/$index/$it" }.also { node.publish(*it.toTypedArray()) } }.flatten()
        assertEveryNodeGetsOnce(listOf("first/0", "first/2") + topics, listOf(a, b, c))

        fun Node.replicas() = applied.filterNot { it.topicName == PROBE }.groupBy { it.topicName.split("/")[1] }.mapValues { (_, messages) -> messages.map { it.replicaOf() }.toSet() }
        assertEquals(mapOf("0" to setOf(null), "1" to setOf("b"), "2" to setOf(null)), a.replicas())
        assertEquals(mapOf("0" to setOf("a"), "1" to setOf(null), "2" to setOf(null)), b.replicas())
        assertEquals(mapOf("0" to setOf(null), "1" to setOf(null), "2" to setOf(null)), c.replicas())
    }

    @Test
    fun `the newest value stays after an outage of both links`() {
        val (portA, portB) = freePort() to freePort()
        val zenohLink = TcpLink(endpoint.substringAfterLast(':').toInt())
        val peerLink = TcpLink(portA)
        val a = Node("a", portA, peer("b", portB))
        val b = Node("b", portB, peer("a", peerLink.port), zenoh = JsonObject().put("Connect", JsonArray().add("tcp/127.0.0.1:${zenohLink.port}")))
        awaitZenoh(a, b)
        startPeerLink(a, b)
        a.retain("value", "1")
        a.retain("cleared", "1")
        await("the first values") { b.retained("value") == "1" && b.retained("cleared") == "1" }

        zenohLink.interrupt()
        peerLink.interrupt()
        await("the outage") { !b.isStreaming() }
        a.retain("value", "2")
        a.retain("cleared", "2")
        zenohLink.restore()
        awaitZenoh(b)
        // Only these arrive through Zenoh
        a.retain("value", "3")
        a.retain("cleared", "")
        await("the last values") { b.retained("value") == "3" && b.retained("cleared") == null }

        peerLink.restore()
        awaitReplay(b, a)
        assertTrue("${b.payloads("value")}", "2" in b.payloads("value"))
        assertEquals("3", b.retained("value"))
        assertNull(b.retained("cleared"))
    }

    @Test
    fun `a broker does not get its own messages back after a long outage`() {
        val (portA, portB) = freePort() to freePort()
        val peerLink = TcpLink(portB)
        val shortMemory = JsonObject().put("Deduplication", JsonObject().put("TtlSeconds", 1))
        val a = Node("a", portA, peer("b", peerLink.port), zenoh = shortMemory)
        // It gets the messages only through Zenoh. They are in its log, because a is not the only consumer
        val b = Node("b", portB, PeerConfig(nodeID = "a", serve = true), PeerConfig(nodeID = "c", serve = true), zenoh = shortMemory)
        awaitZenoh(a, b)
        startPeerLink(a, b)
        peerLink.interrupt()
        await("the outage") { !a.isStreaming() }

        a.retain("value", "1")
        await("the first value") { b.retained("value") == "1" }
        Thread.sleep(1_500)
        a.retain("value", "2")
        await("the second value") { b.retained("value") == "2" }

        peerLink.restore()
        awaitReplay(a, b)
        assertEquals(listOf("1", "2"), a.payloads("value"))
        assertTrue(a.puller.injector.zenohDupSkipped.sum() >= 2)
    }

    @Test
    fun `brokers behind only one of the links get every message`() {
        val (portA, portB, portC) = List(3) { freePort() }
        val otherEndpoint = "tcp/127.0.0.1:${freePort()}"
        val otherRouter = openRouter(otherEndpoint)
        val a = Node("a", portA, peer("b", portB))
        // A peer does not pass on messages from one router to the other one
        val b = Node("b", portB, peer("a", portA), PeerConfig(nodeID = "c", serve = true), zenoh = JsonObject().put("Mode", "peer")
            .put("Connect", JsonArray().add(endpoint).add(otherEndpoint)))
        val c = Node("c", portC, peer("b", portB), isConnected = false)
        val d = Node("d", zenoh = JsonObject().put("Connect", JsonArray().add(otherEndpoint)))
        awaitZenoh(a, b)
        awaitZenoh(d, router = otherRouter)
        startPeerLink(a, b, c)
        assertTrue(c.topics().isEmpty() && d.topics().isEmpty())

        val topics = (1..500).map { "from/a/$it" }
        a.publish(*topics.toTypedArray())
        assertEveryNodeGetsOnce(topics, listOf(a, b, c, d))
    }

    @Test
    fun `messages that arrive before the broker is ready are not lost`() {
        val (portA, portB) = freePort() to freePort()
        val a = Node("a", portA, peer("b", portB))
        val b = Node("b", portB, peer("a", portA))
        awaitZenoh(a, b)
        startPeerLink(a, b)
        a.publish("before")
        await("the first message") { b.topics() == listOf("before") }
        awaitReplay(b, a)
        b.peerLink!!.stop(0)
        vertx.undeploy(b.bus.deploymentID()).join()

        val restarted = Node("b", portB, peer("a", portA), isSubscribed = false)
        Thread.sleep(500)
        a.publish("during/1", "during/2")
        Thread.sleep(500)
        restarted.subscribe()
        startPeerLink(restarted)
        await("the messages") { restarted.topics().size == 2 }
        assertEquals(listOf("during/1", "during/2"), restarted.topics())
    }

    @Test
    fun `brokers behind Zenoh get messages that no client of the broker in between has subscribed`() {
        val (portA, portB) = freePort() to freePort()
        val a = Node("a", portA, peer("b", portB), isConnected = false, usesInterest = true)
        val b = Node("b", portB, peer("a", portA), usesInterest = true, zenoh = JsonObject()
            .put("Allow", JsonArray().add("plant/#").add(PROBE)))
        val c = Node("c")
        awaitZenoh(b, c)
        startPeerLink(a, b)
        await("the interest") {
            a.publish("plant/x")
            c.topics().isNotEmpty()
        }
        // Only what Zenoh passes on
        a.publish("other/x", "plant/y")
        await("the last message") { "plant/y" in c.topics() }
        assertEquals(setOf("plant/x", "plant/y"), b.topics().toSet())
    }

    @Test
    fun `both links carry the messages of several clients in the same order`() {
        val (portA, portB) = freePort() to freePort()
        val peerLink = TcpLink(portA)
        val a = Node("a", portA, peer("b", portB))
        val b = Node("b", portB, peer("a", peerLink.port))
        awaitZenoh(a, b)
        startPeerLink(a, b)
        awaitReplay(b, a)
        val (isFirstApplied, isSecondPublished) = List(2) { CountDownLatch(1) }
        a.beforeSave = {
            if (String(it.payload) == "1") {
                isFirstApplied.countDown()
                isSecondPublished.await(5, TimeUnit.SECONDS)
            }
        }
        peerLink.isStalled = true
        val slowClient = thread { a.retain("value", "1") }
        assertTrue(isFirstApplied.await(5, TimeUnit.SECONDS))
        a.retain("value", "2")
        isSecondPublished.countDown()
        slowClient.join()
        await("both values") { b.payloads("value").size >= 2 }
        peerLink.isStalled = false
        awaitReplay(b, a)
        assertEquals(listOf("1", "2"), b.payloads("value"))
    }

    @Test
    fun `quick updates do not overtake each other on the two links`() {
        val (a, b) = startNodes()
        startPeerLink(a, b)
        val isSecondApplied = CountDownLatch(1)
        b.beforeSave = { message ->
            // The link that is faster with the first message gets stuck
            when (String(message.payload)) {
                "1" -> isSecondApplied.await(1, TimeUnit.SECONDS)
                "2" -> isSecondApplied.countDown()
            }
        }
        a.retain("value", "1")
        a.retain("value", "2")
        await("both values") { b.payloads("value").size >= 2 }
        awaitReplay(b, a)
        assertEquals("2", b.payloads("value").last())
        assertEquals("2", b.retained("value"))
    }

    @Test
    fun `a superseded will is replaced with the current value again`() {
        val (portA, portB) = freePort() to freePort()
        val a = Node("a", portA, peer("b", portB), isConnected = false)
        val b = Node("b", portB, peer("a", portA), isConnected = false)
        startPeerLink(a, b)
        // The client has moved from b to a
        a.retain("status", "online", clientId = "x")
        await("the status") { b.retained("status") == "online" }
        a.connect("x")
        // b notices it late
        b.retain("status", "offline", clientId = "x", isWill = true)
        await("the will") { a.puller.injector.willResent.sum() == 1L }
        await("the current status") { b.retained("status") == "online" }
        assertEquals("online", a.retained("status"))
    }

    @Test
    fun `no link brings the last will of a client that has moved to this broker`() {
        val (portA, portB) = freePort() to freePort()
        val zenohLink = TcpLink(endpoint.substringAfterLast(':').toInt())
        val a = Node("a", portA, peer("b", portB))
        val b = Node("b", portB, peer("a", portA), zenoh = JsonObject().put("Connect", JsonArray().add("tcp/127.0.0.1:${zenohLink.port}")))
        val c = Node("c")
        awaitZenoh(a, b, c)
        startPeerLink(a, b)
        // The client has moved from b to a
        a.connect("x")
        a.retain("status", "online", clientId = "x")
        await("the status") { listOf(b, c).all { it.retained("status") == "online" } }

        // b notices it late, and a has already sent the status again when the last will arrives at c
        zenohLink.isStalled = true
        b.retain("status", "offline", clientId = "x", isWill = true)
        await("the repeated status") { c.payloads("status").size == 2 }
        zenohLink.isStalled = false
        await("the last will") { "offline" in c.payloads("status") }
        await("the current status") { listOf(b, c).all { it.retained("status") == "online" } }
        assertEquals(listOf("online"), a.payloads("status"))
    }

    @Test
    fun `a retained snapshot stays on the broker that pulled it`() {
        val (portA, portB) = freePort() to freePort()
        val a = Node("a", portA, peer("b", portB), isConnected = false)
        a.retain("old", "1")
        val b = Node("b", portB, peer("a", portA))
        // It can already have a newer value
        val c = Node("c")
        awaitZenoh(b, c)
        startPeerLink(a, b)
        await("the snapshot") { b.retained("old") == "1" }
        b.publish("after")
        await("the next message") { c.topics().isNotEmpty() }
        assertEquals(listOf("after"), c.topics())
    }

    @Test
    fun `the log contains the time of native messages`() {
        val (a) = startNodes()
        a.peerLink!!.start()
        router.put(KeyExpr.tryFrom("monstermq/mqtt/native"), ZBytes.from("v"))
        await("the message") { a.topics() == listOf("native") }
        val frames = mutableListOf<ByteArray>()
        a.log.readFor(0, 1, 10, 0, frames)
        val records = frames.map { frame -> RecordView().also { decodeRecord(frame, it) } }
        val time = records.single { it.topicString() == "native" }.publishWallNs / 1_000_000
        // Edge brokers show this time
        assertTrue("$time", System.currentTimeMillis() - time in 0..60_000)
    }

    @Test
    fun `a virtual topic does not open a denied one`() {
        val trees = VirtualTopicTreeManager(vertx, null)
        trees.start().join()
        fun subtree(name: String, target: String) = VtNode(name, null, name, null, VtBinding(VtTree.SUBTREE, target, VtTree.READ_WRITE))
        assertTrue(trees.save(VtTree(VtTree.SCHEMA_VERSION, "test", "Test", "view", null, true,
            listOf(subtree("open", "public"), subtree("closed", "private"))), null).join().success)
        try {
            val c = Node("c", zenoh = JsonObject().put("Deny", JsonArray().add("private/#")))
            awaitZenoh(c)
            listOf("private/1", "view/closed/2", "view/open/3").forEach { router.put(KeyExpr.tryFrom("monstermq/mqtt/$it"), ZBytes.from("v")) }
            await("the allowed message") { "public/3" in c.topics() }
            assertEquals(listOf("public/3"), c.topics())
        } finally {
            trees.delete("test", null).join()
        }
    }

    private companion object {
        const val PROBE = "test-probe"
        val OFFLINE: JsonObject get() = JsonObject().put("multicast", JsonObject().put("enabled", false))
    }
}
