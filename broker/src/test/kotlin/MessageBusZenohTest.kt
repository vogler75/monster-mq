package at.rocworks

import at.rocworks.bus.MessageBusZenoh
import at.rocworks.bus.ZenohConnection
import at.rocworks.bus.ZenohLinks
import at.rocworks.bus.ZenohMessageEnvelope
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.ArchiveGroup
import at.rocworks.handlers.MessageHandler
import at.rocworks.stores.IMessageStore
import at.rocworks.stores.MessageArchiveType
import at.rocworks.stores.MessageStoreMemory
import at.rocworks.stores.MessageStoreType
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.zenoh.Config
import io.zenoh.Session
import io.zenoh.Zenoh
import io.zenoh.bytes.Encoding
import io.zenoh.bytes.ZBytes
import io.zenoh.exceptions.ZError
import io.zenoh.handlers.Callback
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.pubsub.PutOptions
import io.zenoh.query.GetOptions
import io.zenoh.query.Reply
import io.zenoh.sample.Sample
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.net.InetAddress
import java.net.ServerSocket
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Handler
import java.util.logging.Level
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
    private val closeables = mutableListOf<AutoCloseable>()

    private class Bridge(val bus: MessageBusZenoh, private val all: List<BrokerMessage>) {
        val received: List<BrokerMessage> get() = all.filterNot { it.topicName.endsWith(PROBE) }
        val topics: List<String> get() = received.map { it.topicName }
        lateinit var undeploy: () -> Unit
        fun sawProbe() = all.any { it.topicName.endsWith(PROBE) }
    }

    @Before
    fun setUp() {
        router = openRouter()
        vertx = Vertx.vertx()
    }

    private fun openRouter(attempts: Int = 5): Session {
        val port = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }
        endpoint = "tcp/127.0.0.1:$port"
        return try {
            openRouterAt(endpoint)
        } catch (error: ZError) {
            // Another process can take the free port before the router opens it
            if (attempts > 1) openRouter(attempts - 1) else throw error
        }
    }

    private fun openRouterAt(endpoint: String, extra: JsonObject = JsonObject()): Session = Zenoh.open(Config.fromJson(JsonObject()
        .put("mode", "router")
        .put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))
        .put("scouting", JsonObject().put("multicast", JsonObject().put("enabled", false)))
        .mergeIn(extra)
        .encode()))

    private fun deploy(bus: MessageBusZenoh): String =
        vertx.deployVerticle(bus).toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)

    private fun undeploy(deploymentId: String) {
        vertx.undeploy(deploymentId).toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
    }

    @After
    fun tearDown() {
        // Undeploys the bridges, which closes their sessions
        vertx.close().toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
        router.close()
        closeables.forEach { it.close() }
    }

    /** Starts a bridge and waits until a put to [probeKey], which must match its last Allow filter, arrives. */
    private fun startBridge(
        name: String,
        probeKey: String?,
        remotePrefix: String? = "r",
        localPrefix: String = "",
        allow: List<String> = listOf("#"),
        deny: List<String> = emptyList(),
        stores: List<IMessageStore> = emptyList(),
        queries: JsonObject = JsonObject(),
        extra: JsonObject = JsonObject()
    ): Bridge {
        val bus = MessageBusZenoh(name, JsonObject()
            .put("Mode", "client")
            .put("Connect", JsonArray().add(endpoint))
            .apply { if (remotePrefix != null) put("RemotePrefix", remotePrefix) }
            .put("LocalPrefix", localPrefix)
            .put("Allow", JsonArray(allow))
            .put("Deny", JsonArray(deny))
            .put("Queries", queries)
            .mergeIn(extra)) { stores }
        val messages = CopyOnWriteArrayList<BrokerMessage>()
        bus.subscribeToMessageBus { messages.add(it) }
        val deploymentId = deploy(bus)
        val bridge = Bridge(bus, messages)
        bridge.undeploy = { undeploy(deploymentId) }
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

    private inner class Answer(val replies: List<Reply>, val ms: Long) {
        val samples = replies.filterIsInstance<Reply.Success>().map { it.sample }
        val errors = replies.filterIsInstance<Reply.Error>().map { it.error.toString() }
        /** The topics of JSON replies, or the keys of raw replies below the prefix r. */
        val topics = samples.flatMap { sample ->
            if (sample.encoding == Encoding.APPLICATION_JSON) messages(sample).map { it.getString("topic") }
            else listOf(sample.keyExpr.toString().removePrefix("r/"))
        }.sorted()
    }

    private fun messages(sample: Sample): List<JsonObject> = JsonObject(sample.payload.toString()).getJsonArray("messages").map { it as JsonObject }

    private fun query(key: String): Answer = startQuery(key)()

    /** Sends a query and returns a function that collects all replies. Without an answer it ends with an error after the timeout. */
    private fun startQuery(key: String): () -> Answer {
        val start = System.nanoTime()
        val queue = router.get(KeyExpr.tryFrom(key), GetOptions().apply { timeout = Duration.ofSeconds(QUERY_TIMEOUT_S) })
        return {
            val replies = generateSequence {
                (queue.poll(2 * QUERY_TIMEOUT_S, TimeUnit.SECONDS) ?: throw AssertionError("The query [$key] did not end")).orElse(null)
            }.toList()
            Answer(replies, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
        }
    }

    /** A store whose lookups wait for [release]. */
    private class BlockedStore(private val store: IMessageStore) : IMessageStore by store {
        val lookups = AtomicInteger()
        private val latch = CountDownLatch(1)
        fun release() = latch.countDown()
        override fun findMatchingMessages(topicName: String, callback: (BrokerMessage) -> Boolean) {
            lookups.incrementAndGet()
            latch.await(20, TimeUnit.SECONDS)
            store.findMatchingMessages(topicName, callback)
        }
    }

    private fun store(vararg topics: String) = MessageStoreMemory("Test").apply { addAll(topics.map { message(it) }) }

    private fun captureWarnings(block: (List<String>) -> Unit) {
        val warnings = CopyOnWriteArrayList<String>()
        val handler = object : Handler() {
            override fun publish(record: LogRecord) { if (record.level == Level.WARNING) warnings.add(record.message) }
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
    fun `the default remote prefix is monstermq mqtt and an empty one is the root`() {
        val keys = CopyOnWriteArrayList<String>()
        router.declareSubscriber(KeyExpr.tryFrom("**"), Callback<Sample> { keys.add(it.keyExpr.toString()) })
        val default = startBridge("a", "monstermq/mqtt/$PROBE", remotePrefix = null)
        val root = startBridge("b", PROBE, remotePrefix = "")
        keys.clear()

        default.bus.publishMessageToBus(message("x"))
        root.bus.publishMessageToBus(message("y"))

        await("the published topics") { keys.size == 2 }
        assertEquals(setOf("monstermq/mqtt/x", "y"), keys.toSet())
        await("the topic below the prefix") { "monstermq/mqtt/x" in root.topics }
        assertEquals(emptyList<String>(), default.topics)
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
    fun `filters for topics below a first-level wildcard and for an empty level receive them`() {
        val system = startBridge("a", "r/%24a/$PROBE", allow = listOf("+/+", "b/#", "\$a/+"))
        val root = startBridge("b", "data/$PROBE", remotePrefix = "data", localPrefix = "data", allow = listOf("data/", "data/$PROBE"))

        put("r/%24a/x", "v")
        put("data/%00", "v")

        await("the topic starting with $") { system.topics == listOf("\$a/x") }
        await("the topic with an empty level") { root.topics == listOf("data/") }
    }

    @Test
    fun `a topic that is too long for Zenoh is dropped with a warning`() {
        val receiver = startBridge("b", "r/$PROBE")
        val sender = startBridge("a", null)
        captureWarnings { warnings ->
            // Each $ needs three characters in the key. Without the check, Zenoh aborts the process
            listOf("x".repeat(65_533), "x".repeat(65_534), "x" + "$".repeat(22_000), "end").forEach { sender.bus.publishMessageToBus(message(it)) }
            await("the last topic") { "end" in receiver.topics }
            assertEquals(listOf(65_533, 3), receiver.topics.map { it.length })
            assertEquals(1, warnings.count { it.contains("is longer than 65,535 bytes") })
            assertTrue(warnings.toString(), warnings.all { it.length < 300 })
        }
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
    fun `queries without a result end at once`() {
        val failing = object : IMessageStore by MessageStoreMemory("Failing") {
            override fun findMatchingMessages(topicName: String, callback: (BrokerMessage) -> Boolean) = error("broken")
        }
        startBridge("a", "r/$PROBE", stores = listOf(store("plant/x")))
        startBridge("b", "broken/$PROBE", remotePrefix = "broken", stores = listOf(failing))

        listOf("r/none", "r/none/**", "r/plant/+/x", "r/**/none", "broken/x", "broken/**").forEach { key ->
            val answer = query(key)
            assertTrue("[$key] took ${answer.ms} ms", answer.ms < QUERY_TIMEOUT_S * 1_000 / 2)
            assertEquals(key, emptyList<String>(), answer.topics)
            // A failure must not look like a missing value
            val errors = if (key.startsWith("broken")) listOf("The query failed") else emptyList()
            assertEquals(key, errors, answer.errors.map { JsonObject(it).getString("error") })
        }
    }

    @Test
    fun `queries broader than the remote prefix return the data of the broker`() {
        startBridge("a", "site/r/$PROBE", remotePrefix = "site/r", localPrefix = "data",
            stores = listOf(store("data/plant/x", "data/y", "other/z")))

        listOf("**", "site/**", "*/r/**", "site/r/**", "**/r/**").forEach { key ->
            assertEquals(key, listOf("data/plant/x", "data/y"), query(key).topics)
        }
    }

    @Test
    fun `queries return only allowed topics below the local prefix`() {
        val topics = arrayOf("plant/x", "plant/secret/pin", "private/pin", "\$SYS/x", "lab/x/y")
        startBridge("a", "r/lab/x/$PROBE", allow = listOf("plant/#", "lab/+/#"), deny = listOf("plant/secret/#"), stores = listOf(store(*topics)))

        // The query overlaps both filters, but each topic is returned once
        assertEquals(listOf("lab/x/y", "plant/x"), query("r/**").topics)
        assertEquals(listOf("lab/x/y"), query("r/lab/**").topics)
        listOf("r/plant/secret/pin", "r/plant/secret/*", "r/private/pin", "r/*/pin").forEach {
            assertEquals(it, emptyList<String>(), query(it).topics)
        }
    }

    @Test
    fun `query wildcards at any position return only matching topics`() {
        startBridge("a", "r/$PROBE", stores = listOf(store(
            "temp", "plant/a/temp", "plant/b/c/temp", "plant/b/c/press", "private/pin", "plant", "plant/line1/temp", "plant/line2/temp"
        )))

        mapOf(
            "r/**/temp" to listOf("plant/a/temp", "plant/b/c/temp", "plant/line1/temp", "plant/line2/temp", "temp"),
            "r/plant/**/c/*" to listOf("plant/b/c/press", "plant/b/c/temp"),
            "r/plant/line$*/temp" to listOf("plant/line1/temp", "plant/line2/temp"),
            "r/plant/*/temp" to listOf("plant/a/temp", "plant/line1/temp", "plant/line2/temp"),
            "r/p$*/**/p$*" to listOf("plant/b/c/press", "private/pin"),
            "**/press" to listOf("plant/b/c/press"),
            "r/plant/a/temp" to listOf("plant/a/temp")
        ).forEach { (key, topics) -> assertEquals(key, topics, query(key).topics) }
    }

    @Test
    fun `expired messages are not returned`() {
        fun message(topic: String, ageSeconds: Long, payload: String) = BrokerMessage(
            topicName = topic, payload = payload.toByteArray(), qosLevel = 0, isRetain = true, clientId = "test",
            time = Instant.now().minusSeconds(ageSeconds), messageExpiryInterval = 60
        )
        val retained = MessageStoreMemory("Retained").apply { addAll(listOf(message("x", 120, "old"), message("y", 120, "old"), message("z", 0, "new"))) }
        val lastValues = MessageStoreMemory("Lastval").apply { addAll(listOf(message("x", 0, "last"), message("z", 0, "last"))) }
        startBridge("a", "r/$PROBE", stores = listOf(retained, lastValues))

        assertEquals("last", query("r/x").samples.single().payload.toString())
        assertEquals("new", query("r/z").samples.single().payload.toString())
        assertEquals(emptyList<String>(), query("r/y").topics)
        assertEquals(listOf("x", "z"), query("r/*").topics)
    }

    @Test
    fun `a wildcard query returns the data of every broker`() {
        // Names with characters that are not allowed in a key, or that wildcards do not match
        val names = listOf("a", "@b/*$?#\u00e4")
        names.forEachIndexed { index, name ->
            startBridge(name, "r/$PROBE", stores = listOf(store("a/b$index/temp", "a", "temp", "foo$index/x", "only/$index")))
        }

        mapOf(
            "r/a/*/temp" to listOf("a/b0/temp", "a/b1/temp"),
            "r/a/**" to listOf("a", "a", "a/b0/temp", "a/b1/temp"),
            "**/temp" to listOf("a/b0/temp", "a/b1/temp", "temp", "temp"),
            "r/foo$*/x" to listOf("foo0/x", "foo1/x"),
            "r/$*o$*/*" to listOf("foo0/x", "foo1/x", "only/0", "only/1"),
            "**" to listOf("a", "a", "a/b0/temp", "a/b1/temp", "foo0/x", "foo1/x", "only/0", "only/1", "temp", "temp")
        ).forEach { (key, topics) ->
            val answer = query(key)
            assertEquals(key, topics, answer.topics)
            assertEquals(key, names.toSet(), answer.samples.map { JsonObject(it.payload.toString()).getString("brokerId") }.toSet())
            assertEquals(emptyList<String>(), answer.errors)
        }
        // A broker without data stays silent
        assertEquals("a", JsonObject(query("r/only/0$*").samples.single().payload.toString()).getString("brokerId"))
    }

    @Test
    fun `the reply format depends only on the query`() {
        val binary = byteArrayOf(0, -1, 7)
        val messages = listOf(message("x/text", "gr\u00fcn"), BrokerMessage(
            topicName = "x/binary", payload = binary, qosLevel = 1, isRetain = true, clientId = "test"
        ))
        startBridge("a", "r/$PROBE", stores = listOf(MessageStoreMemory("Test").apply { addAll(messages) }))

        val raw = query("r/x/binary").samples.single()
        assertEquals("r/x/binary", raw.keyExpr.toString())
        assertArrayEquals(binary, raw.payload.toBytes())
        val decoded = ZenohMessageEnvelope.decode("x/binary", raw.payload.toBytes(), raw.attachment!!.toBytes())
        assertEquals("a", decoded.origin)
        assertEquals(messages[1].messageUuid, decoded.message.messageUuid)

        // One match gives the same format as several
        val one = messages(query("r/x/t$*").samples.single()).single()
        assertEquals(listOf("x/text", "r/x/text", "gr\u00fcn", "text"), listOf("topic", "key", "payload", "payloadEncoding").map { one.getString(it) })
        val both = messages(query("r/x/*").samples.single()).associateBy { it.getString("topic") }
        assertEquals(setOf("x/text", "x/binary"), both.keys)
        assertEquals("base64", both.getValue("x/binary").getString("payloadEncoding"))
        assertArrayEquals(binary, both.getValue("x/binary").getBinary("payload"))
        assertEquals(1, both.getValue("x/binary").getInteger("qos"))
    }

    @Test
    fun `live messages arrive in order while a store is slow`() {
        val store = BlockedStore(store("x"))
        val bridge = startBridge("a", "r/$PROBE", stores = listOf(store))
        val answer = startQuery("r/x")
        await("the lookup") { store.lookups.get() == 1 }

        val payloads = (1..200).map { it.toString() }
        payloads.forEach { put("r/live", it) }
        await("the live messages") { bridge.received.size == payloads.size }
        assertEquals(payloads, bridge.received.map { String(it.payload) })

        store.release()
        assertEquals(listOf("x"), answer().topics)
    }

    @Test
    fun `messages wait until the broker has loaded its sessions`() {
        val config = JsonObject().put("Mode", "client").put("Connect", JsonArray().add(endpoint)).put("RemotePrefix", "r")
        val (bus, stopped) = List(2) { MessageBusZenoh("b$it", config).let { bus -> bus to deploy(bus) } }
        // Until the router knows both subscriptions
        Thread.sleep(500)
        val payloads = (1..100).map { "$it" }
        payloads.forEach { put("r/x", it) }
        Thread.sleep(200)

        val received = CopyOnWriteArrayList<String>()
        bus.first.subscribeToMessageBus { received.add(String(it.payload)) }
        await("the messages") { received.size == payloads.size }
        assertEquals(payloads, received)

        // They must not delay the stop
        val start = System.nanoTime()
        undeploy(stopped.second)
        val ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
        assertTrue("$ms ms", ms < 1_500)
    }

    @Test
    fun `queries above the limits are rejected with an error`() {
        val store = BlockedStore(store("x"))
        startBridge("a", "r/$PROBE", stores = listOf(store), queries = JsonObject().put("MaxConcurrent", 1).put("MaxQueued", 1))

        val running = startQuery("r/x")
        await("the lookup") { store.lookups.get() == 1 }
        val queued = startQuery("r/*")
        val rejected = query("r/x")
        assertEquals(listOf("Too many queries"), rejected.errors.map { JsonObject(it).getString("error") })
        assertTrue("${rejected.ms} ms", rejected.ms < QUERY_TIMEOUT_S * 1_000 / 2)
        assertEquals(1, store.lookups.get())

        store.release()
        assertEquals(listOf("x"), running().topics)
        assertEquals(listOf("x"), queued().topics)
    }

    @Test
    fun `the number of results is limited and the reply says so`() {
        val all = store("a/1", "a/2", "a/3", "b/1", "b/2")
        // As the SQL stores do, this one goes on after the callback has returned false
        val persistent = object : IMessageStore by all {
            override fun findMatchingMessages(topicName: String, callback: (BrokerMessage) -> Boolean) =
                all.findMatchingMessages(topicName) { callback(it); true }
        }
        startBridge("a", "r/$PROBE", stores = listOf(persistent, store("c")), queries = JsonObject().put("MaxResults", 3))

        mapOf("r/**" to true, "r/a/*" to false, "r/b/*" to false).forEach { (key, truncated) ->
            val document = JsonObject(query(key).samples.single().payload.toString())
            assertEquals(key, truncated, document.getBoolean("truncated"))
            assertEquals(key, if (key == "r/b/*") 2 else 3, document.getJsonArray("messages").size())
        }
    }

    @Test
    fun `stopping the bridge ends open queries with an error`() {
        val store = BlockedStore(store("x"))
        val bridge = startBridge("a", "r/$PROBE", stores = listOf(store), queries = JsonObject().put("MaxConcurrent", 1))
        val answers = List(5) { startQuery("r/x") }
        await("the lookup") { store.lookups.get() == 1 }
        // Sent after the queries, so the bridge has all of them when this arrives
        put("r/after", "v")
        await("the queries") { "after" in bridge.topics }

        bridge.undeploy()
        answers.forEach { answer ->
            val result = answer()
            assertEquals(listOf("The broker is shutting down"), result.errors.map { JsonObject(it).getString("error") })
            assertTrue("${result.ms} ms", result.ms < QUERY_TIMEOUT_S * 1_000 / 2)
        }

        // The worker finds its result after the query was answered; using the query again would crash the process
        store.release()
        await("the end of the worker") { Thread.getAllStackTraces().keys.none { it.name.startsWith("zenoh-query-") } }
        System.gc()
        assertEquals(1, store.lookups.get())
    }

    @Test
    fun `queries with many wildcards do not block the workers`() {
        val stored = store("a".repeat(60), List(60) { "a" }.joinToString("/"), "x")
        startBridge("a", "r/$PROBE", stores = listOf(stored), queries = JsonObject().put("MaxConcurrent", 1))

        // KeyExpr.intersects needs minutes to years for these topics
        listOf("r/" + "$*a".repeat(30) + "b", "r/" + "**/a/".repeat(4) + "b").forEach { key ->
            val answer = query(key)
            assertEquals(key, listOf(0, 0), listOf(answer.samples.size, answer.errors.size))
        }
        assertEquals(listOf("a".repeat(60)), query("r/" + "$*a".repeat(30)).topics)
        listOf("r/" + "**/a/".repeat(5) + "b", "r/**/" + "$*a".repeat(30) + "b", "r/" + "*/".repeat(20_000) + "b").forEach { key ->
            assertEquals(listOf("The query has too many wildcards"), query(key).errors.map { JsonObject(it).getString("error") })
        }
        // Without wildcards only the length is limited
        assertEquals(emptyList<String>(), query("r/" + "a/".repeat(32_000) + "b").run { topics + errors })
        assertEquals(listOf("x"), query("r/x").topics)
    }

    @Test
    fun `stored topics that have no key do not break a query`() {
        // GraphQL accepts half of a character as a JSON escape
        startBridge("a", "r/$PROBE", stores = listOf(store("a/\uD83D", "a/x", "b".repeat(70_000))))
        assertEquals(listOf("a/x"), query("r/**").topics)
    }

    @Test
    fun `query limits must be positive`() {
        listOf("MaxConcurrent", "MaxQueued", "MaxResults").forEach { name ->
            val config = JsonObject().put("Queries", JsonObject().put(name, 0))
            val error = assertThrows(IllegalArgumentException::class.java) { MessageBusZenoh("a", config) }
            assertTrue(error.message, error.message!!.contains("Zenoh.Queries.$name"))
        }
    }

    @Test
    fun `brokers with the same NodeName receive each other and log a warning`() {
        captureWarnings { warnings ->
            val first = startBridge("same", "r/$PROBE")
            val second = startBridge("same", "r/$PROBE")
            repeat(3) { first.bus.publishMessageToBus(message("first/$it")) }
            await("the messages") { second.topics.size == 3 }
            // The own messages do not come back
            assertEquals(emptyList<String>(), first.topics)
            assertEquals(1, warnings.count { it.contains("uses the NodeName [same]") })

            second.bus.publishMessageToBus(message("second"))
            await("the message") { first.topics == listOf("second") }
            assertEquals(2, warnings.count { it.contains("uses the NodeName [same]") })

            // The sender chooses the id of its run, so the warning must not depend on it
            repeat(100) { run ->
                router.put(KeyExpr.tryFrom("r/$run"), ZBytes.from("v"), PutOptions().apply {
                    attachment = ZBytes.from(ZenohMessageEnvelope.encode("same", "run $run", message("$run")))
                })
            }
            await("the messages") { "99" in first.topics && "99" in second.topics }
            assertEquals(2, warnings.size)
        }
    }

    @Test
    fun `a message of the previous run is delivered without a warning about the NodeName`() {
        fun put(topic: String, time: Instant) = router.put(KeyExpr.tryFrom("r/$topic"), ZBytes.from("v"), PutOptions().apply {
            val message = BrokerMessage(topicName = topic, payload = ByteArray(0), qosLevel = 1, isRetain = false, clientId = "test", time = time)
            attachment = ZBytes.from(ZenohMessageEnvelope.encode("a", "other run", message))
        })
        captureWarnings { warnings ->
            val bridge = startBridge("a", "r/$PROBE")
            put("before", Instant.now().minusSeconds(60))
            await("the old message") { bridge.topics == listOf("before") }
            assertEquals(emptyList<String>(), warnings)
            put("after", Instant.now())
            await("the new message") { bridge.topics == listOf("before", "after") }
            assertEquals(1, warnings.size)
        }
    }

    @Test
    fun `the broker starts without a router and connects later`() {
        router.close()
        captureWarnings { warnings ->
            val bridge = startBridge("a", null, stores = listOf(store("stored")))
            bridge.bus.publishMessageToBus(message("lost"))
            assertEquals(1, warnings.count { it.contains("Unable to open the Zenoh session") })

            router = openRouterAt(endpoint)
            val keys = CopyOnWriteArrayList<String>()
            router.declareSubscriber(KeyExpr.tryFrom("**"), Callback<Sample> { keys.add(it.keyExpr.toString()) })
            await("the connection") {
                put("r/$PROBE", "")
                bridge.sawProbe()
            }
            bridge.bus.publishMessageToBus(message("sent"))
            await("the message") { "r/sent" in keys }
            assertFalse("r/lost" in keys)
            assertEquals(listOf("stored"), query("r/stored").topics)
            // Retries are not logged one by one
            assertEquals(warnings.toString(), 1, warnings.size)
        }
    }

    @Test
    fun `the bridge survives a restart of the router`() {
        val bridge = startBridge("a", "r/$PROBE", stores = listOf(store("stored")))
        captureWarnings { warnings ->
            router.close()
            await("the warning") { warnings.any { it.contains("lost the connection") } }
            bridge.bus.publishMessageToBus(message("lost"))

            router = openRouterAt(endpoint)
            await("the connection") {
                put("r/back", "v")
                "back" in bridge.topics
            }
            val keys = CopyOnWriteArrayList<String>()
            router.declareSubscriber(KeyExpr.tryFrom("r/sent"), Callback<Sample> { keys.add(it.keyExpr.toString()) })
            await("the message") {
                bridge.bus.publishMessageToBus(message("sent"))
                keys.isNotEmpty()
            }
            assertEquals(listOf("stored"), query("r/stored").topics)
            assertEquals(warnings.toString(), 1, warnings.size)
        }
    }

    @Test
    fun `stopping the broker ends the connection attempts`() {
        router.close()
        val bridge = startBridge("a", null)
        bridge.undeploy()
        router = openRouterAt(endpoint)
        // The next attempt would follow after one second
        Thread.sleep(2_000)
        assertEquals(0, router.info().peersZid().size)
        assertTrue(Thread.getAllStackTraces().keys.none { it.name == "zenoh-connection" })
    }

    @Test
    fun `a node that does not answer does not delay the stop`() {
        ServerSocket(0, 10, InetAddress.getLoopbackAddress()).use { silent ->
            val bridge = startBridge("a", null, extra = JsonObject().put("Mode", "peer")
                .put("Connect", JsonArray().add("tcp/127.0.0.1:${silent.localPort}"))
                .put("Config", JsonObject().put("scouting", JsonObject().put("multicast", JsonObject().put("enabled", false)))))
            silent.accept().use {
                val start = System.nanoTime()
                bridge.undeploy()
                val ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
                assertTrue("The stop took $ms ms", ms < 6_000)
            }
        }
    }

    @Test
    fun `a session that opens while the broker stops is closed`() {
        val opening = CountDownLatch(1)
        val stopped = CountDownLatch(1)
        lateinit var opened: Session
        val connection = ZenohConnection("test", open = {
            opening.countDown()
            // As the native code does, this ignores an interrupt
            while (stopped.count > 0) try { stopped.await() } catch (_: InterruptedException) { }
            Zenoh.open(Config.fromJson("""{"mode": "client", "connect": {"endpoints": ["$endpoint"]}}""")).also { opened = it }
        }, setUp = { throw AssertionError("The session must not be used") }, reason = { it.toString() }, ZenohLinks(isClient = true), Logger.getAnonymousLogger())
        val start = connection.start()
        assertTrue(opening.await(5, TimeUnit.SECONDS))
        connection.close()
        assertTrue(start.failed())
        stopped.countDown()
        await("the end of the attempt") { Thread.getAllStackTraces().keys.none { it.name == "zenoh-connection" } }
        assertTrue(opened.isClosed())
        assertNull(connection.session)
    }

    @Test
    fun `an unreachable router stops the start only with RequireConnection`() {
        router.close()
        val config = JsonObject().put("Mode", "client").put("Connect", JsonArray().add(endpoint)).put("RequireConnection", true)
        captureWarnings { warnings ->
            val error = assertThrows(ExecutionException::class.java) { deploy(MessageBusZenoh("a", config)) }
            assertTrue(error.toString(), error.message!!.contains("Unable to start Zenoh federation"))
            await("the end of the attempts") { Thread.getAllStackTraces().keys.none { it.name == "zenoh-connection" } }
            // There is no further attempt, so nothing may announce one
            assertEquals(emptyList<String>(), warnings)
        }
        router = openRouterAt(endpoint)
    }

    @Test
    fun `an invalid configuration fails at once`() {
        listOf("127.0.0.1:7447", "tcp/", "http/127.0.0.1:7447").forEach { invalid ->
            listOf("client", "peer").forEach { mode ->
                assertThrows("$mode $invalid", Exception::class.java) {
                    deploy(MessageBusZenoh("a", JsonObject().put("Mode", mode).put("Connect", JsonArray().add(invalid))))
                }
            }
        }
    }

    @Test
    fun `an invalid filter in Allow or Deny stops the broker`() {
        listOf("Allow", "Deny").forEach { setting ->
            listOf("plant/secret#", "plant/#/pin", "plant/sec+", "", null).forEach { filter ->
                val error = assertThrows("$setting $filter", IllegalArgumentException::class.java) {
                    MessageBusZenoh("a", JsonObject().put(setting, JsonArray().add("a/#").add(filter)))
                }
                assertTrue(error.message, error.message!!.startsWith("Zenoh.$setting: "))
            }
        }
    }

    @Test
    fun `a router with user and password accepts the bridge only with its credentials`() {
        router.close()
        val users = File.createTempFile("zenoh-users", ".txt").apply { deleteOnExit(); writeText("router:r-pw\nbroker:b-pw\n") }
        router = openRouterAt(endpoint, JsonObject("""{"transport": {"auth": {"usrpwd":
            {"user": "router", "password": "r-pw", "dictionary_file": "${users.path}"}}}}"""))

        captureWarnings { warnings ->
            listOf(JsonObject(), JsonObject().put("User", "broker").put("Password", "wrong-pw")).forEach { extra ->
                startBridge("a", null, extra = extra).undeploy()
            }
            assertEquals(2, warnings.count { it.contains("Unable to open the Zenoh session") })
            assertTrue(warnings.toString(), warnings.none { it.contains("wrong-pw") })
        }

        val bridge = startBridge("a", "r/$PROBE", extra = JsonObject().put("User", "broker").put("Password", "b-pw"))
        put("r/x", "v")
        await("the sample") { bridge.topics == listOf("x") }
    }

    @Test
    fun `a peer with user and password accepts others only with a dictionary file`() {
        router.close()
        val users = File.createTempFile("zenoh-users", ".txt").apply { deleteOnExit(); writeText("other:o-pw\n") }
        val offline = JsonObject().put("multicast", JsonObject().put("enabled", false))
        fun startPeer(login: JsonObject) = startBridge("a", null, extra = JsonObject().put("Mode", "peer").put("Connect", JsonArray())
            .put("User", "broker").put("Password", "b-pw")
            .put("Config", JsonObject().put("scouting", offline).put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))
                .put("transport", JsonObject().put("auth", JsonObject().put("usrpwd", login)))))
        fun connect() = Zenoh.open(Config.fromJson("""{"mode": "peer", "scouting": {"multicast": {"enabled": false}}, "listen": {"endpoints": []},
            "connect": {"endpoints": ["$endpoint"]}, "transport": {"auth": {"usrpwd": {"user": "other", "password": "o-pw"}}}}"""))

        captureWarnings { warnings ->
            val bridge = startPeer(JsonObject())
            assertTrue(warnings.toString(), warnings.single().contains("other nodes cannot connect to this peer"))
            router = connect()
            Thread.sleep(1_500)
            assertEquals(0, router.info().peersZid().size)
            router.close()
            bridge.undeploy()
        }
        captureWarnings { warnings ->
            val bridge = startPeer(JsonObject().put("dictionary_file", users.path))
            router = connect()
            await("the connection of the other peer") {
                put("r/x", "v")
                "x" in bridge.topics
            }
            assertEquals(emptyList<String>(), warnings)
        }
    }

    @Test
    fun `native settings let a peer listen on a fixed address`() {
        router.close()
        val offline = JsonObject().put("multicast", JsonObject().put("enabled", false))
        val bridge = startBridge("a", null, extra = JsonObject().put("Mode", "peer").put("Connect", JsonArray())
            .put("Config", JsonObject().put("scouting", offline).put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))))

        router = Zenoh.open(Config.fromJson(JsonObject().put("mode", "peer").put("scouting", offline)
            .put("listen", JsonObject().put("endpoints", JsonArray()))
            .put("connect", JsonObject().put("endpoints", JsonArray().add(endpoint))).encode()))
        await("the connection of the other peer") {
            put("r/x", "v")
            "x" in bridge.topics
        }
    }

    @Test
    fun `a burst of QoS 1 messages arrives completely and in order`() {
        // Not through the router: Zenoh shares its threads between all sessions of a process, so a router that waits
        // for a receiver in the same process can keep it from reading
        router.close()
        val sender = startBridge("a", null, extra = JsonObject().put("Mode", "peer").put("Connect", JsonArray()).put("Config", JsonObject()
            .put("scouting", JsonObject().put("multicast", JsonObject().put("enabled", false)))
            .put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))))
        // Slower than the sender, so that the messages have to wait
        val link = linkTo(endpoint, bytesPerSecond = 20_000_000)
        val receiver = startBridge("b", null, extra = JsonObject().put("Connect", JsonArray().add("tcp/127.0.0.1:${link.port}")))
        await("the connection") {
            sender.bus.publish(listOf("probe"))
            receiver.topics.isNotEmpty()
        }
        val topics = (1..10_000).map { "burst/$it" }
        sender.bus.publish(topics, 4_096)
        await("the last message") { receiver.topics.last() == topics.last() }
        val received = receiver.topics.filter { it != "probe" }
        assertEquals("first missing: ${(topics - received.toSet()).take(3)}", topics.size, received.size)
        assertTrue("The order has changed", topics == received)
    }

    @Test
    fun `a receiver that hangs does not block the publisher`() {
        val release = CountDownLatch(1)
        router.declareSubscriber(KeyExpr.tryFrom("r/**"), Callback<Sample> { release.await(20, TimeUnit.SECONDS) })
        val sender = startBridge("a", null)
        val sent = AtomicInteger()
        sender.bus.publish(listOf("first"), sent = sent)
        await("the connection") { sent.get() == 1 }
        val payload = ByteArray(65_536)
        var maxMs = 0L
        captureWarnings { warnings ->
            repeat(3_000) {
                val start = System.nanoTime()
                sender.bus.publishMessageToBus(BrokerMessage(topicName = "x/$it", payload = payload, qosLevel = 1, isRetain = false, clientId = "test"))
                maxMs = maxOf(maxMs, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
            }
            assertTrue(warnings.toString(), warnings.any { it.contains("Zenoh is too slow") })
        }
        release.countDown()
        assertTrue("A call took $maxMs ms", maxMs < 1_000)
    }

    private fun MessageBusZenoh.publish(topics: List<String>, size: Int = 1, sent: AtomicInteger = AtomicInteger()) = topics.forEach {
        publishMessageToBus(BrokerMessage(topicName = it, payload = ByteArray(size), qosLevel = 1, isRetain = false, clientId = "test")) { sent.incrementAndGet() }
    }

    /** The topics of the messages that arrive at a session. */
    private fun topicsAt(session: Session): List<String> = CopyOnWriteArrayList<String>().also { topics ->
        session.declareSubscriber(KeyExpr.tryFrom("r/x/**"), Callback<Sample> { topics.add(it.keyExpr.toString().removePrefix("r/")) })
    }

    private fun linkTo(endpoint: String, bytesPerSecond: Long = Long.MAX_VALUE) =
        TcpLink(endpoint.substringAfterLast(':').toInt(), bytesPerSecond).also(closeables::add)

    @Test
    fun `messages wait while the only link is interrupted`() {
        val link = linkTo(endpoint)
        val received = topicsAt(router)
        val bridge = startBridge("a", "r/$PROBE", extra = JsonObject().put("Connect", JsonArray().add("tcp/127.0.0.1:${link.port}")))
        link.interrupt()
        Thread.sleep(200)
        val topics = (1..1_000).map { "x/$it" }
        val sent = AtomicInteger()
        bridge.bus.publish(topics, sent = sent)
        Thread.sleep(500)
        assertEquals(0, sent.get())

        link.restore()
        await("the messages") { sent.get() == topics.size && received.size >= topics.size }
        assertEquals(topics, received)
    }

    @Test
    fun `messages wait for a node that comes back later than the sender`() {
        val links = List(2) { linkTo(endpoint) }
        val retry = JsonObject("""{"connect": {"retry": {"period_init_ms": 100, "period_max_ms": 100}}}""")
        val (sender, receiver) = links.mapIndexed { index, link ->
            startBridge("$index", "r/$PROBE", extra = JsonObject().put("Connect", JsonArray().add("tcp/127.0.0.1:${link.port}")).put("Config", retry))
        }
        links.forEach { it.interrupt() }
        Thread.sleep(200)
        val topics = (1..500).map { "x/$it" }
        sender.bus.publish(topics)
        links.forEach { it.restore(); Thread.sleep(700) }
        await("the last message") { receiver.topics.lastOrNull() == topics.last() }
        assertEquals(topics, receiver.topics)
    }

    @Test
    fun `messages wait while the only link stalls`() {
        val link = linkTo(endpoint)
        val received = topicsAt(router)
        // Zenoh gives up a message after 0.3 seconds and closes the link. Until then, it takes all others without sending them
        val impatient = JsonObject("""{"transport": {"link": {"tx": {"queue": {"congestion_control": {"block": {"wait_before_close": 300000}}}}}}}""")
        val bridge = startBridge("a", "r/$PROBE", extra = JsonObject()
            .put("Connect", JsonArray().add("tcp/127.0.0.1:${link.port}")).put("Config", impatient))
        link.isStalled = true
        val topics = (1..600).map { "x/$it" }
        bridge.bus.publish(topics, size = 65_536)
        Thread.sleep(2_000)
        link.isStalled = false
        await("the last message") { received.lastOrNull() == topics.last() }
        // What was already on the way is lost, but not the messages behind it
        val lost = topics - received.toSet()
        assertTrue("${lost.size} messages are lost", lost.size < 200)
        assertEquals(topics - lost.toSet(), received.distinct())
    }

    @Test
    fun `a peer knows the clients that are connected to it`() {
        router.close()
        val offline = JsonObject().put("multicast", JsonObject().put("enabled", false))
        val bridge = startBridge("a", null, extra = JsonObject().put("Mode", "peer").put("Connect", JsonArray())
            .put("Config", JsonObject().put("scouting", offline).put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))))
        router = Zenoh.open(Config.fromJson("""{"mode": "client", "connect": {"endpoints": ["$endpoint"]}}"""))
        val received = topicsAt(router)
        val sent = AtomicInteger()
        await("a message") {
            bridge.bus.publish(listOf("x/1"), sent = sent)
            received.isNotEmpty()
        }
        await("the number of sent messages") { sent.get() >= received.size }
    }

    @Test
    fun `a peer knows the clients that connect while it starts`() {
        router.close()
        // With scouting, Zenoh normally waits for half a second before the bridge can observe the connections
        val scouting = JsonObject().put("multicast", JsonObject().put("address", "224.0.0.224:${endpoint.substringAfterLast(':')}").put("interface", "lo"))
        val client = CompletableFuture.supplyAsync {
            Zenoh.open(Config.fromJson("""{"mode": "client", "connect": {"endpoints": ["$endpoint"], "timeout_ms": 20000, "exit_on_failure": true,
                "retry": {"period_init_ms": 50, "period_max_ms": 50}}, "scouting": {"multicast": {"enabled": false}}}"""))
        }
        // The client is already trying, and everything that the bridge needs is loaded
        Thread.sleep(500)
        val bridge = startBridge("a", null, extra = JsonObject().put("Mode", "peer").put("Connect", JsonArray())
            .put("Config", JsonObject().put("scouting", scouting).put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))))
        router = client.get(20, TimeUnit.SECONDS)
        val received = topicsAt(router)
        await("a message") {
            bridge.bus.publish(listOf("x/1"))
            received.isNotEmpty()
        }
    }

    @Test
    fun `messages wait for a node that starts much later`() {
        router.close()
        val offline = JsonObject().put("multicast", JsonObject().put("enabled", false))
        val bridge = startBridge("a", null, extra = JsonObject().put("Mode", "peer").put("Connect", JsonArray())
            .put("Config", JsonObject().put("scouting", offline).put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))))
        Thread.sleep(31_000)
        bridge.bus.publish(listOf("x/before"))
        router = Zenoh.open(Config.fromJson("""{"mode": "peer", "connect": {"endpoints": ["$endpoint"]}, "listen": {"endpoints": []}, "scouting": {"multicast": {"enabled": false}}}"""))
        val received = topicsAt(router)
        bridge.bus.publish(listOf("x/after"))
        await("the messages") { received.size == 2 }
        assertEquals(listOf("x/before", "x/after"), received)
    }

    private fun openPeer(endpoint: String) = Zenoh.open(Config.fromJson(JsonObject().put("mode", "peer").put("scouting", OFFLINE)
        .put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint))).encode())).also(closeables::add)

    @Test
    fun `the others get every message although a node is always too slow`() {
        router.close()
        router = openPeer(endpoint)
        val slowPort = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }
        val slow = topicsAt(openPeer("tcp/127.0.0.1:$slowPort"))
        val slowLink = TcpLink(slowPort, bytesPerSecond = 600_000).also(closeables::add)
        val healthy = topicsAt(router)
        val bridge = startBridge("a", null, extra = JsonObject().put("Mode", "peer")
            .put("Connect", JsonArray().add(endpoint).add("tcp/127.0.0.1:${slowLink.port}"))
            .put("Config", JsonObject().put("scouting", OFFLINE).put("listen", JsonObject().put("endpoints", JsonArray()))))
        await("both nodes") {
            bridge.bus.publish(listOf("x/probe"))
            healthy.isNotEmpty() && slow.isNotEmpty()
        }

        // 1 MB/s, a quarter of it with QoS 1
        val start = System.nanoTime()
        val topics = (1..20_000).map { "x/$it" }
        var maxDelay = 0
        topics.forEachIndexed { index, topic ->
            while (System.nanoTime() - start < index * 1_000_000L) Thread.sleep(1)
            bridge.bus.publishMessageToBus(BrokerMessage(topicName = topic, payload = ByteArray(1_000), qosLevel = if (index % 4 == 0) 1 else 0, isRetain = false, clientId = "test"))
            maxDelay = maxOf(maxDelay, index - healthy.size)
        }
        await("all messages") { healthy.toSet().containsAll(topics) }
        // The sender waits for 9 seconds before the slow node loses messages
        assertTrue("The healthy node was $maxDelay messages behind", maxDelay < 13_000)
        assertTrue("The slow node got ${slow.size} messages", slow.size < topics.size)
    }

    @Test
    fun `a slow node does not hold up the others when the queue is full`() {
        router.close()
        router = openPeer(endpoint)
        val (slowPort, size) = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort } to 65_536
        val slow = topicsAt(openPeer("tcp/127.0.0.1:$slowPort"))
        val slowLink = TcpLink(slowPort, bytesPerSecond = 1_000_000).also(closeables::add)
        val healthy = topicsAt(router)
        val bridge = startBridge("a", null, extra = JsonObject().put("Mode", "peer")
            .put("Connect", JsonArray().add(endpoint).add("tcp/127.0.0.1:${slowLink.port}"))
            .put("Publish", JsonObject().put("MaxQueuedMb", 35))
            .put("Config", JsonObject().put("scouting", OFFLINE).put("listen", JsonObject().put("endpoints", JsonArray()))))
        await("both nodes") {
            bridge.bus.publish(listOf("x/probe"))
            healthy.isNotEmpty() && slow.isNotEmpty()
        }

        // 10 times as much as the slow link can take
        val start = System.nanoTime()
        val topics = (1..1_200).map { "x/$it" }
        var maxDelay = 0
        topics.forEachIndexed { index, topic ->
            while (System.nanoTime() - start < index * 6_250_000L) Thread.sleep(1)
            bridge.bus.publish(listOf(topic), size)
            maxDelay = maxOf(maxDelay, index - healthy.size)
        }
        await("the last message") { healthy.lastOrNull() == topics.last() }
        val lost = topics - healthy.toSet()
        // Only those of about one second, until the sender notices that the queue is full
        assertTrue("The healthy node lost ${lost.size} messages", lost.size < 200)
        assertTrue("The healthy node was $maxDelay messages behind", maxDelay < 5 * 160)
        assertTrue("The slow node got ${slow.size} messages", slow.size < 600)
    }

    @Test
    fun `only messages that Zenoh has sent are reported`() {
        val bridge = startBridge("a", "r/plant/$PROBE", localPrefix = "data", allow = listOf("data/plant/#", "other/#"), deny = listOf("+/plant/secret"))
        val sent = CopyOnWriteArrayList<String>()
        fun publish(vararg topics: String) = topics.forEach { topic -> bridge.bus.publishMessageToBus(message(topic)) { sent.add(topic) } }

        publish("data/plant/secret", "other/x", "denied/x", "data/plant/x", "data/lab/x", "data/plant/y")
        await("the messages") { sent.size >= 2 }

        router.close()
        captureWarnings { warnings -> await("the loss of the connection") { warnings.isNotEmpty() } }
        publish("data/plant/offline")
        bridge.undeploy()
        publish("data/plant/stopped")
        assertEquals(listOf("data/plant/x", "data/plant/y"), sent)
    }

    private companion object {
        const val QUERY_TIMEOUT_S = 3L
        const val PROBE = "test-probe"
        val OFFLINE: JsonObject = JsonObject().put("multicast", JsonObject().put("enabled", false)).put("gossip", JsonObject().put("enabled", false))
    }
}
