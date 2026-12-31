package at.rocworks

import at.rocworks.bus.IMessageBus
import at.rocworks.cluster.DataReplicator
import at.rocworks.cluster.SetMapReplicator
import at.rocworks.data.MqttSubscription
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito

/** A node keeps the route to itself as long as one of its clients or listeners needs it. */
class OwnRouteTest {
    private val topic = "a/#"
    private val vertx = Vertx.vertx()
    private val singleton = Monster::class.java.getDeclaredField("singleton").apply { isAccessible = true }
    private val previousMonster = singleton.get(null)
    private lateinit var routes: SetMapReplicator
    private lateinit var sessions: SessionHandler

    @Before
    fun setUp() {
        singleton.set(null, Mockito.mock(Monster::class.java)) // Not clustered, its node id is "local"
        vertx.eventBus().registerDefaultCodec(MqttSubscription::class.java, at.rocworks.data.MqttSubscriptionCodec())
        routes = SetMapReplicator(vertx, "test.own.routes")
        sessions = SessionHandler(Mockito.mock(ISessionStoreAsync::class.java), Mockito.mock(IQueueStoreAsync::class.java),
            Mockito.mock(IMessageBus::class.java), Mockito.mock(MessageHandler::class.java), false)
        sessions.init(vertx, vertx.orCreateContext)
        set("topicNodeMapping", routes)
        set("clientNodeMapping", DataReplicator<String>(vertx, "test.own.clients"))
    }

    @After
    fun tearDown() {
        singleton.set(null, previousMonster)
        vertx.close()
    }

    private fun set(field: String, value: Any) =
        SessionHandler::class.java.getDeclaredField(field).apply { isAccessible = true }.set(sessions, value)

    /** What happens when another node has removed this subscription */
    private fun deletedOnOtherNode(clientId: String) =
        SessionHandler::class.java.getDeclaredMethod("applySubscriptionDeleted", MqttSubscription::class.java)
            .apply { isAccessible = true }.invoke(sessions, MqttSubscription(clientId, topic, MqttQoS.AT_LEAST_ONCE))

    @Test
    fun listenerWithTheSameIdStopsOnAnotherNode() {
        sessions.registerMessageListener("kafka", listOf(topic)) { }
        deletedOnOtherNode("graphql-kafka")
        assertEquals(setOf("local"), routes.getSet(topic))

        sessions.unregisterMessageListener("kafka")
        assertEquals(null, routes.getSet(topic))
    }

    @Test
    fun internalClientsShareTheRoute() {
        sessions.subscribeInternalClient("flow1", topic, 1)
        sessions.subscribeInternalClient("flow2", topic, 1)
        sessions.unsubscribeInternalClient("flow1", topic)
        assertEquals(setOf("local"), routes.getSet(topic))

        sessions.unsubscribeInternalClient("flow2", topic)
        assertEquals(null, routes.getSet(topic))
    }
}
