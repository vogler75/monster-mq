package at.rocworks

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.zenoh.Config
import io.zenoh.Zenoh
import io.zenoh.handlers.Callback
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.sample.Sample
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken
import org.eclipse.paho.client.mqttv3.MqttAsyncClient
import org.eclipse.paho.client.mqttv3.MqttCallback
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.io.File
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.URI
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit

/** Complete brokers in processes of their own. Their Zenoh peers use only the loopback interface and no discovery. */
class ZenohProcessTest {
    private val dir = Files.createTempDirectory("zenoh-process").toFile()
    private val brokers = mutableListOf<Broker>()
    private val clients = mutableListOf<MqttClient>()

    private fun freePort() = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }

    private inner class Broker(val name: String, settings: JsonObject) {
        val port = freePort()
        private val logFile = File(dir, "$name.log")
        val log: String get() = logFile.readText()
        val process: Process

        init {
            val home = File(dir, name).apply { mkdirs() }
            val config = JsonObject()
                .put("NodeName", name).put("NodeId", name).put("TCP", port)
                .put("DefaultStoreType", "SQLITE").put("SQLite", JsonObject().put("Path", home.path))
                .mergeIn(settings)
            listOf("GraphQL", "MCP", "Metrics", "Dashboard", "Redfish").forEach { config.put(it, JsonObject().put("Enabled", false)) }
            // JSON is valid YAML
            val file = File(dir, "$name.yaml").apply { writeText(config.encodePrettily()) }
            process = ProcessBuilder(File(System.getProperty("java.home"), "bin/java").path,
                "-cp", System.getProperty("java.class.path"), "at.rocworks.MonsterKt", "-config", file.path)
                .directory(home).redirectErrorStream(true).redirectOutput(logFile).start()
            brokers.add(this)
        }

        fun awaitStart() = await("the MQTT port of $name", 90) {
            assertTrue("$name has stopped\n$log", process.isAlive)
            runCatching { Socket("127.0.0.1", port).close() }.isSuccess
        }

        fun client(received: MutableList<String> = mutableListOf()): MqttClient =
            MqttClient("tcp://127.0.0.1:$port", "client-${clients.size}", MemoryPersistence()).also { client ->
                client.setCallback(object : MqttCallback {
                    override fun connectionLost(cause: Throwable?) {}
                    override fun deliveryComplete(token: IMqttDeliveryToken?) {}
                    override fun messageArrived(topic: String, message: MqttMessage) {
                        received.add("$topic=$message" + if (message.isRetained) " retained" else "")
                    }
                })
                client.timeToWait = 20_000
                client.connect()
                clients.add(client)
            }
    }

    private fun MqttClient.send(topic: String, payload: String, qos: Int = 1, retain: Boolean = false) =
        publish(topic, payload.toByteArray(), qos, retain)

    private fun await(what: String, seconds: Long = 20, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds)
        while (!condition()) {
            if (System.nanoTime() > deadline) fail("Timeout waiting for $what\n" + brokers.joinToString("\n") { "--- ${it.name}\n${it.log.takeLast(4_000)}" })
            Thread.sleep(50)
        }
    }

    @After
    fun tearDown() {
        clients.forEach { client -> runCatching { client.disconnectForcibly(100, 100); client.close() } }
        brokers.forEach { it.process.destroy() }
        brokers.forEach { if (!it.process.waitFor(15, TimeUnit.SECONDS)) it.process.destroyForcibly() }
        dir.deleteRecursively()
    }

    @Test
    fun `two brokers linked by Zenoh and PeerLink deliver each message once`() {
        val (zenohA, zenohB, peerA, peerB) = List(4) { freePort() }
        fun settings(listen: Int, connect: Int?, peerPort: Int, peer: String, peerAddress: Int) = JsonObject()
            .put("Zenoh", JsonObject().put("Enabled", true).put("Mode", "peer")
                .put("Connect", JsonArray().apply { if (connect != null) add("tcp/127.0.0.1:$connect") })
                .put("Config", JsonObject()
                    .put("listen", JsonObject().put("endpoints", JsonArray().add("tcp/127.0.0.1:$listen")))
                    .put("scouting", JsonObject().put("multicast", JsonObject().put("enabled", false)))))
            .put("PeerLink", JsonObject().put("Enabled", true).put("AllowUnauthenticatedPeers", true)
                .put("Listener", JsonObject().put("Address", "127.0.0.1").put("Port", peerPort).put("AllowedNetworks", JsonArray().add("127.0.0.0/8")))
                .put("Peers", JsonArray().add(JsonObject().put("NodeId", peer).put("Address", "127.0.0.1:$peerAddress").put("Serve", true))))
        val a = Broker("broker-a", settings(zenohA, null, peerA, "broker-b", peerB))
        val b = Broker("broker-b", settings(zenohB, zenohA, peerB, "broker-a", peerA))
        listOf(a, b).forEach { it.awaitStart() }

        val (atA, atB) = List(2) { CopyOnWriteArrayList<String>() }
        val (clientA, clientB) = a.client(atA) to b.client(atB)
        listOf(clientA, clientB).forEach { it.subscribe("plant/#", 1) }
        await("both links") { listOf(a, b).all { it.log.contains("streaming from source") } }
        await("the Zenoh link") {
            clientA.send("plant/probe", "a")
            clientB.send("plant/probe", "b")
            "plant/probe=b" in atA && "plant/probe=a" in atB
        }
        // The probes may have used one link only, and PeerLink needs a moment for the subscriptions
        Thread.sleep(1_000)
        listOf(atA, atB).forEach { it.clear() }

        val expected = (1..100).flatMap { listOf("plant/a/$it=$it", "plant/b/$it=$it") }
        for (i in 1..100) {
            clientA.send("plant/a/$i", "$i", qos = i % 3)
            clientB.send("plant/b/$i", "$i", qos = i % 3)
        }
        await("the messages") { listOf(atA, atB).all { it.containsAll(expected) } }
        Thread.sleep(1_500)
        listOf(atA, atB).forEach { assertEquals(expected.sorted(), it.sorted()) }

        // Without this, the test would also pass with only one link
        for (port in listOf(peerA, peerB)) {
            val source = JsonObject(URI("http://127.0.0.1:$port/peerlink/v1/status").toURL().readText()).getJsonArray("sources").getJsonObject(0)
            val records = source.getLong("injected") + source.getLong("zenohDupSkipped")
            assertTrue(source.encode(), records >= 100)
        }

        clientA.send("plant/retained", "kept", retain = true)
        await("the retained message") { "plant/retained=kept" in atB }
        val late = CopyOnWriteArrayList<String>()
        await("the stored retained message") {
            late.clear()
            b.client(late).subscribe("plant/retained", 1)
            Thread.sleep(300)
            late.isNotEmpty()
        }
        assertEquals(listOf("plant/retained=kept retained"), late)
    }

    @Test
    fun `acknowledged messages reach Zenoh although the broker stops`() {
        val endpoint = "tcp/127.0.0.1:${freePort()}"
        fun startBroker(name: String, link: TcpLink) = Broker(name, JsonObject().put("Zenoh", JsonObject().put("Enabled", true)
            .put("Mode", "client").put("Connect", JsonArray().add("tcp/127.0.0.1:${link.port}")))).also { it.awaitStart() }
        // Returns after the broker has acknowledged all messages
        fun Broker.publish(numbers: List<String>) {
            val client = MqttAsyncClient("tcp://127.0.0.1:$port", "publisher", MemoryPersistence())
            client.connect(MqttConnectOptions().apply { maxInflight = 1_000 }).waitForCompletion(20_000)
            numbers.map { client.publish("x/$it", ByteArray(65_536), 1, false) }.forEach { it.waitForCompletion(20_000) }
            client.disconnect().waitForCompletion(20_000)
            client.close()
        }
        val received = CopyOnWriteArrayList<String>()
        Zenoh.open(Config.fromJson("""{"mode": "router", "listen": {"endpoints": ["$endpoint"]}, "scouting": {"multicast": {"enabled": false}}}""")).use { router ->
            router.declareSubscriber(KeyExpr.tryFrom("**"), Callback<Sample> { received.add(it.keyExpr.toString().substringAfterLast('/')) })
            // More than the network buffers can take, so that some of them still wait in the broker
            TcpLink(endpoint.substringAfterLast(':').toInt(), bytesPerSecond = 10_000_000).use { link ->
                val broker = startBroker("a", link)
                val numbers = (1..180).map { "$it" }
                broker.publish(numbers)
                broker.process.destroy()
                assertTrue("The broker does not stop", broker.process.waitFor(20, TimeUnit.SECONDS))
                await("the last message") { received.lastOrNull() == numbers.last() }
                assertEquals(numbers, received)
            }

            // If the network is too slow for this, the broker stops nevertheless and says so
            TcpLink(endpoint.substringAfterLast(':').toInt(), bytesPerSecond = 100_000).use { link ->
                val broker = startBroker("b", link)
                broker.publish((1..180).map { "$it" })
                broker.process.destroy()
                assertTrue("The broker does not stop", broker.process.waitFor(20, TimeUnit.SECONDS))
                assertTrue(broker.log, Regex("Discarded \\d+ messages that Zenoh could not send").containsMatchIn(broker.log))
            }
        }
    }

    @Test
    fun `the broker runs with the low latency transport of Zenoh`() {
        val endpoint = "tcp/127.0.0.1:${freePort()}"
        val lowLatency = JsonObject("""{"scouting": {"multicast": {"enabled": false}}, "transport": {"unicast": {"lowlatency": true, "qos": {"enabled": false}}}}""")
        val received = CopyOnWriteArrayList<String>()
        // Connected before the broker looks for the links that are already open
        Zenoh.open(Config.fromJson(lowLatency.copy().put("mode", "peer").put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint))).encode())).use { node ->
            node.declareSubscriber(KeyExpr.tryFrom("**"), Callback<Sample> { received.add(it.keyExpr.toString()) })
            val broker = Broker("a", JsonObject().put("Zenoh", JsonObject().put("Enabled", true)
                .put("Connect", JsonArray().add(endpoint)).put("Config", lowLatency)))
            broker.awaitStart()
            broker.client().send("x", "v")
            await("the message") { "monstermq/mqtt/x" in received }
            assertTrue(broker.log, broker.process.isAlive)
        }
    }

    @Test
    fun `the broker runs without its Zenoh router but not with an invalid configuration`() {
        fun zenoh(endpoint: String) = JsonObject().put("Zenoh", JsonObject()
            .put("Enabled", true).put("Mode", "client").put("Connect", JsonArray().add(endpoint)))
        val unreachable = "tcp/127.0.0.1:${freePort()}"
        val offline = Broker("offline", zenoh(unreachable))
        val disabled = Broker("disabled", zenoh(unreachable).put("Features", JsonObject().put("Zenoh", false)))
        val invalid = Broker("invalid", zenoh("http/127.0.0.1:1"))

        for (broker in listOf(offline, disabled)) {
            broker.awaitStart()
            val received = CopyOnWriteArrayList<String>()
            broker.client(received).run { subscribe("x", 1); send("x", "v") }
            await("the message") { received == listOf("x=v") }
        }
        assertTrue(offline.log, offline.log.contains("Unable to open the Zenoh session"))
        assertTrue(disabled.log, disabled.log.contains("Zenoh.Enabled is ignored"))
        assertFalse(disabled.log, disabled.log.contains("Zenoh session"))

        assertTrue("The broker with the invalid configuration runs", invalid.process.waitFor(60, TimeUnit.SECONDS))
        assertNotEquals(0, invalid.process.exitValue())
        assertTrue(invalid.log, invalid.log.contains("Zenoh.Connect"))
    }
}
