package at.rocworks

import at.rocworks.cluster.DataReplicator
import at.rocworks.cluster.SetMapReplicator
import at.rocworks.data.BrokerMessage
import at.rocworks.data.MqttSubscription
import at.rocworks.stores.WILL_DELAY
import at.rocworks.stores.sqlite.SQLiteVerticle
import at.rocworks.stores.sqlite.SessionStoreSQLite
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.File
import java.util.concurrent.TimeUnit

/** What the other nodes need to clean up after a failed node and to publish the last wills of its clients. */
class NodeFailureTest {
    private lateinit var vertx: Vertx

    @Before
    fun setUp() {
        vertx = Vertx.vertx()
    }

    @After
    fun tearDown() {
        await(vertx.close())
    }

    private fun <T> await(future: Future<T>): T =
        future.toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)

    private fun will(clientId: String, text: String) = BrokerMessage(
        topicName = "will/$clientId", payload = text.toByteArray(), qosLevel = 1, isRetain = true, clientId = clientId
    )

    @Test
    fun onlyConnectedClientsOfTheNodeAreReturnedWithTheirWill() {
        val dbFile = File.createTempFile("monstermq-will-", ".db")
        dbFile.deleteOnExit()
        val store = SessionStoreSQLite(dbFile.absolutePath)
        await(vertx.deployVerticle(SQLiteVerticle()))
        await(vertx.deployVerticle(store))
        val none = JsonObject()

        store.setClient("plain", "node1", true, true, none)
        store.setClient("will", "node1", false, true, none)
        store.setLastWill("will", will("will", "gone"))
        store.setClient("delayed", "node1", false, true, JsonObject().put(WILL_DELAY, 30L))
        store.setLastWill("delayed", will("delayed", ""))
        // Disconnected before the node failed, so its will must not be published
        store.setClient("offline", "node1", false, true, none)
        store.setLastWill("offline", will("offline", "gone"))
        store.setConnected("offline", "node1", false)
        store.setClient("other", "node2", true, true, none)
        // Late write of the node it was connected to before
        store.setConnected("other", "node1", false)
        // Connected again without a will
        store.setClient("again", "node1", false, true, none)
        store.setLastWill("again", will("again", "old"))
        store.setLastWill("again", null)
        // A will alone is no session
        store.setLastWill("deleted", will("deleted", "gone"))
        assertFalse(store.isPresent("deleted"))

        val wills = HashMap<String, Triple<Boolean, BrokerMessage?, Long>>()
        store.iterateNodeClients("node1") { clientId, cleanSession, lastWill, willDelay ->
            wills[clientId] = Triple(cleanSession, lastWill, willDelay)
        }

        assertEquals(setOf("plain", "will", "delayed", "again"), wills.keys)
        val nodes = HashSet<String>()
        store.iterateConnectedClients { _, nodeId -> nodes.add(nodeId) }
        assertEquals(setOf("node1", "node2"), nodes)
        assertEquals(Triple(true, null, 0L), wills["plain"])
        assertEquals(Triple(false, null, 0L), wills["again"])
        val message = wills["will"]!!.second!!
        assertEquals("will/will", message.topicName)
        assertArrayEquals("gone".toByteArray(), message.payload)
        assertEquals(1, message.qosLevel)
        assertTrue(message.isRetain && message.isWill && message.messageUuid.isNotEmpty())
        assertEquals(0L, wills["will"]!!.third)
        assertEquals(0, wills["delayed"]!!.second!!.payload.size)
        assertEquals(30L, wills["delayed"]!!.third)

        // "plain" and "will" connect to another node before their old sessions are ended
        val subscription = { clientId: String -> MqttSubscription(clientId, "t/$clientId", MqttQoS.AT_LEAST_ONCE) }
        store.setClient("lost", "node1", true, true, none)
        store.addSubscriptions(listOf("plain", "delayed", "lost", "other").map(subscription))
        store.setClient("plain", "node2", true, true, none)
        store.setClient("will", "node2", false, true, none)
        store.endNodeSessions("node1", listOf("plain", "will", "delayed", "again", "lost"))

        val sessions = HashMap<String, Boolean>()
        store.iterateAllSessions { clientId, _, connected, _ -> sessions[clientId] = connected }
        assertEquals(
            mapOf("plain" to true, "will" to true, "delayed" to false, "again" to false, "offline" to false, "other" to true),
            sessions
        )
        val subscribed = HashSet<String>()
        store.iterateSubscriptions { _, clientId, _, _, _, _, _ -> subscribed.add(clientId) }
        assertEquals(setOf("plain", "delayed", "other"), subscribed)
    }

    @Test
    fun clientsAndTopicsOfTheFailedNodeAreForgotten() {
        val clients = DataReplicator<String>(vertx, "test.failure.clients")
        clients.put("lost", "node1")
        clients.put("moved", "node1")
        clients.put("moved", "node2")
        assertTrue(clients.removeValueLocally("node1"))
        assertFalse(clients.containsKey("lost"))
        assertEquals("node2", clients.get("moved"))

        val topics = SetMapReplicator(vertx, "test.failure.topics")
        listOf("a/b", "a/#").forEach { topics.addToSet(it, "node1") }
        topics.addToSet("a/#", "node2")
        topics.removeValueFromAllSets("node1")
        assertEquals(setOf("node2"), topics.findValuesMatchingTopic("a/b"))
        assertEquals(setOf("a/#"), topics.keys())
    }
}
