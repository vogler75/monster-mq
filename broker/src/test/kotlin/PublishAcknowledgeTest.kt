package at.rocworks

import at.rocworks.auth.UserManager
import at.rocworks.bus.EventBusAddresses
import at.rocworks.bus.IMessageBus
import at.rocworks.cluster.DataReplicator
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import at.rocworks.stores.QueueStoreType
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.Message
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito
import java.io.DataInputStream
import java.io.EOFException
import java.io.IOException
import java.net.Socket
import java.net.SocketTimeoutException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread

/** When publishers get the PUBACK or PUBREC of a message. Topics below data/ have an offline subscriber with a persistent session. */
class PublishAcknowledgeTest {
    private val vertx = Vertx.vertx()
    private val settings = HashMap<String, Any?>() // Of Monster, to be restored
    private val sockets = ArrayList<Client>()

    private val writes = CopyOnWriteArrayList<List<String>>()
    private val accepted = AtomicInteger() // Messages the broker has read and published
    @Volatile private var onWrite: () -> Future<Void> = { Future.succeededFuture() }
    private var port = 0
    private lateinit var handler: SessionHandler

    private fun set(name: String, value: Any?) {
        val field = Monster::class.java.getDeclaredField(name).apply { isAccessible = true }
        settings.putIfAbsent(name, field.get(null))
        field.set(null, value)
    }

    @Before
    fun setUp() = set("singleton", Mockito.mock(Monster::class.java)) // Not clustered

    @After
    fun tearDown() {
        sockets.forEach { it.close() }
        vertx.close().join()
        settings.forEach { (name, value) -> set(name, value) }
    }

    private fun start() {
        val sessionStore = Mockito.mock(ISessionStoreAsync::class.java) { call ->
            @Suppress("UNCHECKED_CAST")
            when (call.method.name) {
                "iterateAllSessions" -> {
                    (call.arguments[0] as (String, String, Boolean, Boolean) -> Unit)("subscriber", "local", false, false)
                    Future.succeededFuture<Void>()
                }
                "iterateSubscriptions" -> {
                    (call.arguments[0] as (String, String, Int, Boolean, Int, Boolean, Int) -> Unit)("data/#", "subscriber", 2, false, 0, false, 0)
                    Future.succeededFuture<Void>()
                }
                "isPresent" -> Future.succeededFuture(false)
                else -> if (call.method.returnType == Future::class.java) Future.succeededFuture<Void>() else Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }
        val queueStore = Mockito.mock(IQueueStoreAsync::class.java) { call ->
            @Suppress("UNCHECKED_CAST")
            when (call.method.name) {
                "enqueueMessages" -> {
                    writes.add((call.arguments[0] as List<Pair<BrokerMessage, List<String>>>).map { String(it.first.payload) })
                    onWrite()
                }
                "getType" -> QueueStoreType.POSTGRES
                else -> if (call.method.returnType == Future::class.java) Future.succeededFuture<Void>() else Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }
        val messageHandler = Mockito.mock(MessageHandler::class.java) { call ->
            // Not the metrics of the broker
            if (call.method.name == "saveMessage" && !(call.arguments[0] as BrokerMessage).topicName.startsWith("$")) accepted.incrementAndGet()
            if (call.method.returnType == Future::class.java) Future.succeededFuture<Void>() else Mockito.RETURNS_DEFAULTS.answer(call)
        }
        handler = SessionHandler(sessionStore, queueStore, Mockito.mock(IMessageBus::class.java), messageHandler, true)
        vertx.deployVerticle(handler).join()
        val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
        server.endpointHandler { MqttClient.deployEndpoint(vertx, it, handler, Mockito.mock(UserManager::class.java)) }
        port = server.listen().join().actualPort()
    }

    private fun <T> Future<T>.join(): T = toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)

    private fun await(what: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (!condition()) { assertTrue("Timeout waiting for $what, accepted ${accepted.get()}, $writes", System.nanoTime() < deadline); Thread.sleep(2) }
    }

    /** Sends and reads single packets. Received packets are written as type, packet id and reason code. */
    private inner class Client(id: String, private val version: Int = 4, clean: Boolean = true, keepAlive: Int = 0) {
        private val socket = Socket("127.0.0.1", port)
        private val input = DataInputStream(socket.getInputStream().buffered())
        private val output = socket.getOutputStream().buffered()

        init {
            sockets.add(this)
            val isV5 = version == 5
            // With MQTT 5, a session that is not clean has a Session Expiry Interval
            val properties = when { !isV5 -> byteArrayOf(); clean -> byteArrayOf(0); else -> byteArrayOf(5, 17, 0, 0, 1, 0) }
            packet(0x10, byteArrayOf(0, 4) + "MQTT".toByteArray() + byteArrayOf(version.toByte(), if (clean) 2 else 0, 0, keepAlive.toByte()) +
                properties + byteArrayOf(0, id.length.toByte()) + id.toByteArray())
            assertTrue(read(5000)!!.startsWith("CONNACK"))
        }

        fun packet(type: Int, body: ByteArray, flush: Boolean = true) = synchronized(output) {
            output.write(type)
            var n = body.size
            do { val digit = n and 127; n = n shr 7; output.write(if (n > 0) digit or 128 else digit) } while (n > 0)
            output.write(body)
            if (flush) output.flush()
        }

        fun publish(id: Int, topic: String, text: String, qos: Int = 1, dup: Boolean = false, flush: Boolean = true) =
            packet(0x30 or (qos shl 1) or (if (dup) 8 else 0), byteArrayOf(0, topic.length.toByte()) + topic.toByteArray() +
                byteArrayOf((id shr 8).toByte(), id.toByte()) + (if (version == 5) byteArrayOf(0) else byteArrayOf()) + text.toByteArray(), flush)

        fun release(id: Int) = packet(0x62, byteArrayOf((id shr 8).toByte(), id.toByte()))
        fun ping() = packet(0xC0, byteArrayOf())

        /** null if nothing comes, "closed" at the end */
        fun read(timeoutMs: Int = 300): String? {
            socket.soTimeout = timeoutMs
            try {
                val type = input.readUnsignedByte() shr 4
                var (length, shift) = 0 to 0
                do { val digit = input.readUnsignedByte(); length = length or ((digit and 127) shl shift); shift += 7 } while (digit > 127)
                val body = ByteArray(length).also { input.readFully(it) }
                val name = mapOf(2 to "CONNACK", 4 to "PUBACK", 5 to "PUBREC", 7 to "PUBCOMP", 13 to "PINGRESP", 14 to "DISCONNECT")[type] ?: "$type"
                if (type !in 4..7) return name
                val code = if (body.size > 2) body[2].toInt() and 255 else 0
                return "$name ${((body[0].toInt() and 255) shl 8) or (body[1].toInt() and 255)}" + if (code != 0) " 0x${code.toString(16)}" else ""
            } catch (e: SocketTimeoutException) {
                return null
            } catch (e: EOFException) {
                return "closed"
            } catch (e: IOException) {
                return "closed"
            }
        }

        fun close() = socket.close()
    }

    @Test
    fun `PUBACK follows the write and keeps the order`() {
        start()
        val written = Promise.promise<Void>()
        onWrite = { written.future() }
        val client = Client("publisher")
        client.publish(1, "data/a", "1")
        client.publish(2, "other/a", "2") // Needs no write
        client.publish(3, "data/a", "3", qos = 2)
        await("the write") { writes.size == 1 }
        assertEquals(null, client.read())
        // Clients that need no store do not wait
        val other = Client("other")
        other.publish(7, "other/b", "7")
        assertEquals("PUBACK 7", other.read(5000))
        written.complete()
        assertEquals(listOf("PUBACK 1", "PUBACK 2", "PUBREC 3"), List(3) { client.read(5000) })
    }

    @Test
    fun `no acknowledgement during an outage and one after it`() {
        start()
        onWrite = { Future.failedFuture("No database") }
        val client = Client("publisher", version = 5)
        client.publish(1, "data/a", "1")
        client.publish(2, "data/a", "2")
        await("some attempts") { writes.size >= 3 }
        client.ping()
        assertEquals("PINGRESP", client.read(5000))
        assertEquals(null, client.read())
        onWrite = { Future.succeededFuture() }
        assertEquals(listOf("PUBACK 1", "PUBACK 2"), List(2) { client.read(5000) })
        assertEquals(null, client.read())
    }

    @Test
    fun `a full queue stops the publisher and loses nothing`() {
        set("messageQueueSize", 10)
        start()
        var round = 0
        for (version in 4..5) for (qos in 1..2) {
            writes.clear()
            accepted.set(0)
            val written = Promise.promise<Void>()
            onWrite = { if (written.future().isComplete) Future.succeededFuture() else written.future() }
            val client = Client("publisher${++round}", version)
            val count = 2000
            client.publish(1, "data/a", "1", qos)
            await("the write") { writes.size == 1 }
            val sender = thread { for (id in 2..count) client.publish(id, "data/a", "$id ".padEnd(1000), qos, flush = id % 10 == 0) }
            await("the full queue") { handler.isMessageQueueFull }
            assertEquals(null, client.read(500))
            val acceptedCount = accepted.get()
            assertTrue("$acceptedCount messages", acceptedCount < 500) // What one read from the socket contains
            // A publisher that does not wait is not stopped, so its message is rejected
            handler.publishMessage(BrokerMessage(topicName = "data/a", payload = "rejected".toByteArray(), qosLevel = 1, isRetain = false, clientId = "other"))
            // Another client is stopped with its first message
            val second = Client("second$round", version)
            second.publish(1, "data/a", "second", qos)
            assertEquals(null, second.read())
            written.complete()
            val name = if (qos == 1) "PUBACK" else "PUBREC"
            assertEquals("$name 1", second.read(5000))
            for (id in 1..count) assertEquals("$name $id", client.read(5000))
            sender.join()
            assertEquals((1..count).map { "$it" }, writes.flatten().map { it.trim() } - "second")
        }
    }

    @Test
    fun `a message that could not be routed is not acknowledged`() {
        set("publishBulkProcessingEnabled", true)
        start()
        val clients = (4..5).flatMap { version -> (1..2).map { qos -> Triple(Client("publisher$version$qos", version), version, qos) } }
        // Causes an exception when a message is added to the queue
        SessionHandler::class.java.getDeclaredField("queueSeq").apply { isAccessible = true }.set(handler, null)
        clients.forEach { (client, version, qos) ->
            client.publish(1, "data/a", "1", qos)
            assertEquals(if (version == 4) "closed" else if (qos == 1) "PUBACK 1 0x80" else "PUBREC 1 0x80", client.read(5000))
        }
    }

    @Test
    fun `a repeated message that still waits is not written again`() {
        start()
        val written = Promise.promise<Void>()
        onWrite = { written.future() }
        for (qos in 1..2) Client("publisher$qos").publish(1, "data/a", "$qos", qos)
        await("the messages") { accepted.get() == 2 }
        var clients = emptyList<Client>()
        repeat(5) {
            clients.forEach { it.close() }
            clients = (1..2).map { qos -> Client("publisher$qos").also { it.publish(1, "data/a", "$qos", qos, dup = true) } }
            assertEquals(null, clients[1].read())
        }
        // Another message with the same packet id
        clients[0].publish(1, "data/a", "3", dup = true)
        await("the other message") { accepted.get() == 3 }
        written.complete()
        assertEquals(listOf("PUBACK 1", "PUBACK 1", "PUBREC 1"), List(2) { clients[0].read(5000) } + clients[1].read(5000))
        assertEquals(listOf("1", "2", "3"), writes.flatten().sorted())
        // Nothing is kept after the write
        clients[0].publish(1, "data/a", "1", dup = true)
        assertEquals("PUBACK 1", clients[0].read(5000))
        assertEquals(4, writes.flatten().size)
    }

    @Test
    fun `a message is written once when its publisher has gone`() {
        start()
        val written = Promise.promise<Void>()
        onWrite = { written.future() }
        val client = Client("publisher")
        client.publish(1, "data/a", "1")
        client.publish(2, "data/a", "2")
        await("the write") { writes.size == 1 && accepted.get() == 2 }
        assertEquals(null, client.read())
        client.close()
        await("the end of the connection") { handler.getClientDetails("publisher") == null }
        written.complete()
        await("the other message") { writes.flatten().size == 2 }
        Thread.sleep(100)
        assertEquals(listOf("1", "2"), writes.flatten())
        // The next connection gets no acknowledgement of the previous one
        assertEquals(null, Client("publisher").read())
    }

    @Test
    fun `QoS 2 is stored before the PUBREC and passed on once`() {
        start()
        val written = Promise.promise<Void>()
        onWrite = { written.future() }
        var client = Client("publisher", clean = false)
        client.publish(1, "data/a", "1", qos = 2)
        await("the write") { writes.size == 1 }
        client.publish(1, "data/a", "1", qos = 2, dup = true)
        assertEquals(null, client.read())
        client.close()

        client = Client("publisher", clean = false)
        client.publish(1, "data/a", "1", qos = 2, dup = true)
        assertEquals(null, client.read())
        written.complete()
        assertEquals("PUBREC 1", client.read(5000))
        client.publish(1, "data/a", "1", qos = 2, dup = true)
        assertEquals("PUBREC 1", client.read(5000))
        client.release(1)
        assertEquals("PUBCOMP 1", client.read(5000))
        client.release(1)
        assertEquals("PUBCOMP 1", client.read(5000))

        // After the PUBREL the packet id belongs to a new message
        client.publish(1, "data/a", "2", qos = 2)
        assertEquals("PUBREC 1", client.read(5000))
        // The client has lost its state and starts again with the same packet id
        client.publish(1, "data/a", "3", qos = 2)
        assertEquals("PUBREC 1", client.read(5000))
        assertEquals(listOf("1", "2", "3"), writes.flatten())
    }

    @Test
    fun `another node gets the packet ids of stored QoS 2 messages`() {
        start()
        val client = Client("publisher", clean = false)
        client.publish(1, "data/a", "1", qos = 2)
        client.publish(2, "data/a", "2", qos = 2)
        client.publish(3, "data/a", "3", qos = 2)
        assertEquals(listOf("PUBREC 1", "PUBREC 2", "PUBREC 3"), List(3) { client.read(5000) })
        client.release(2)
        assertEquals("PUBCOMP 2", client.read(5000))
        val reply = vertx.eventBus().request<Boolean>(EventBusAddresses.Node.releaseClient("local"), "publisher").join()
        assertTrue(reply.body())
        assertEquals("1,3", reply.headers().get("Qos2PacketIds"))
    }

    /** The publisher was connected to another node before. */
    private fun startClustered(): DataReplicator<String> {
        val monster = Mockito.mock(Monster::class.java)
        Monster::class.java.getDeclaredField("isClustered").apply { isAccessible = true }.set(monster, true)
        set("singleton", monster)
        start()
        @Suppress("UNCHECKED_CAST")
        val nodes = SessionHandler::class.java.getDeclaredField("clientNodeMapping").apply { isAccessible = true }.get(handler) as DataReplicator<String>
        nodes.put("publisher", "other")
        return nodes
    }

    @Test
    fun `packet ids follow a client that changes the node again before they have arrived`() {
        startClustered()
        val request = CompletableFuture<Message<String>>()
        vertx.eventBus().consumer<String>(EventBusAddresses.Node.releaseClient("other")) { request.complete(it) }
        val client = Client("publisher", clean = false)
        client.publish(1, "data/a", "1", qos = 2, dup = true)
        client.publish(2, "data/a", "2", qos = 1)
        request.get(10, TimeUnit.SECONDS)
        client.close()
        await("the message that needs no packet id") { writes.flatten() == listOf("2") } // The connection has ended
        val reply = vertx.eventBus().request<Boolean>(EventBusAddresses.Node.releaseClient("local"), "publisher")
        Thread.sleep(200)
        assertTrue(!reply.isComplete)
        request.get().reply(true, DeliveryOptions().addHeader("Qos2PacketIds", "1,3"))
        assertEquals("1,3", reply.join().headers().get("Qos2PacketIds"))
        assertEquals(listOf("2"), writes.flatten())
    }

    @Test
    fun `packet ids of an earlier connection to the same node are not used`() = reconnectAfterOtherNode { it.put("publisher", "other") }

    @Test
    fun `packet ids of an earlier connection are not used when the node in between has failed`() = reconnectAfterOtherNode { it.remove("publisher") }

    private fun reconnectAfterOtherNode(moveClient: (DataReplicator<String>) -> Unit) {
        val nodes = startClustered()
        vertx.eventBus().consumer<String>(EventBusAddresses.Node.releaseClient("other")) { it.reply(true) }
        val client = Client("publisher", clean = false)
        client.publish(1, "data/a", "1", qos = 2)
        assertEquals("PUBREC 1", client.read(5000))
        client.close()
        // The other node has completed the message and has not stored this one
        moveClient(nodes)
        val next = Client("publisher", clean = false)
        next.publish(1, "data/a", "2", qos = 2, dup = true)
        assertEquals("PUBREC 1", next.read(5000))
        assertEquals(listOf("1", "2"), writes.flatten())
    }

    @Test
    fun `a stored QoS 2 message of another node is not passed on again`() {
        startClustered()
        vertx.eventBus().consumer<String>(EventBusAddresses.Node.releaseClient("other")) {
            it.reply(true, DeliveryOptions().addHeader("Qos2PacketIds", "1,3"))
        }
        val client = Client("publisher", clean = false)
        (1..3).forEach { client.publish(it, "data/a", "$it", qos = 2, dup = true) }
        assertEquals(listOf("PUBREC 1", "PUBREC 2", "PUBREC 3"), List(3) { client.read(5000) })
        client.release(1)
        assertEquals("PUBCOMP 1", client.read(5000))
        assertEquals(listOf("2"), writes.flatten())
    }

    @Test
    fun `bulk processing acknowledges after the write`() {
        set("publishBulkProcessingEnabled", true)
        start()
        val written = Promise.promise<Void>()
        onWrite = { written.future() }
        val client = Client("publisher")
        client.publish(1, "other/a", "1")
        assertEquals("PUBACK 1", client.read(5000))
        client.publish(2, "data/a", "2")
        client.publish(3, "other/a", "3")
        client.publish(4, "data/b", "4", qos = 2)
        await("the write") { writes.size == 1 }
        assertEquals(null, client.read())
        written.complete()
        assertEquals(listOf("PUBACK 2", "PUBACK 3", "PUBREC 4"), List(3) { client.read(5000) })
    }

    @Test
    fun `bulk processing does not delay acknowledgements`() {
        set("publishBulkProcessingEnabled", true)
        set("publishBulkTimeoutMs", 60_000L)
        start()
        val client = Client("publisher")
        for (id in 1..50) {
            client.publish(id, if (id % 2 == 0) "other/a" else "data/a", "$id")
            assertEquals("PUBACK $id", client.read(5000))
        }
        // A message that arrives while a worker is busy
        val (isBusy, isReleased) = CountDownLatch(1) to CountDownLatch(1)
        handler.registerMessageListener("listener", listOf("busy")) { isBusy.countDown(); isReleased.await(10, TimeUnit.SECONDS) }
        client.publish(51, "busy", "51")
        isBusy.await(10, TimeUnit.SECONDS)
        client.publish(52, "other/a", "52")
        assertEquals(null, client.read())
        isReleased.countDown()
        assertEquals(listOf("PUBACK 51", "PUBACK 52"), List(2) { client.read(5000) })

        val clients = (1..4).map { Client("publisher$it") }
        for (id in 1..2000) clients.forEach { it.publish(id, "other/$id", "$id", flush = id % 20 == 0) }
        clients.forEach { for (id in 1..2000) assertEquals("PUBACK $id", it.read(5000)) }
    }

    @Test
    fun `the broker stops reading when too many messages wait`() {
        start()
        val written = Promise.promise<Void>()
        onWrite = { written.future() }
        val client = Client("publisher", keepAlive = 1)
        val count = 50_000
        val sender = thread { for (id in 1..count) client.publish(id, "data/a", "$id ".padEnd(100), flush = id == count) }
        await("the write") { writes.size == 1 }
        // Longer than the keep-alive allows without a packet
        assertEquals(null, client.read(4000))
        assertTrue("${accepted.get()} messages", accepted.get() in 1000..1100)
        written.complete()
        for (id in 1..count) assertEquals("PUBACK $id", client.read(5000))
        sender.join()
        assertEquals(count, writes.flatten().size)
    }

    @Test
    fun `waiting can be switched off`() {
        set("acknowledgeAfterWrite", false)
        start()
        onWrite = { Promise.promise<Void>().future() }
        val client = Client("publisher")
        client.publish(1, "data/a", "1")
        client.publish(2, "data/a", "2", qos = 2)
        assertEquals(listOf("PUBACK 1", "PUBREC 2"), List(2) { client.read(5000) })
    }
}
