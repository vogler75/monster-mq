package at.rocworks

import at.rocworks.bus.IMessageBus
import at.rocworks.data.BrokerMessage
import at.rocworks.data.PeerForward
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import io.vertx.core.Future
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito

class MessageBusMetricsTest {
    private val vertx = Vertx.vertx()
    private val singleton = Monster::class.java.getDeclaredField("singleton").apply { isAccessible = true }
    private val previousMonster = singleton.get(null)

    /** Takes only the topics below sent. */
    private class ExternalBus : IMessageBus {
        override val isExternalTransport = true
        override fun subscribeToMessageBus(callback: (BrokerMessage) -> Unit): Future<Void> = Future.succeededFuture()
        override fun publishMessageToBus(message: BrokerMessage, onSent: () -> Unit) {
            if (message.topicName.startsWith("sent/")) onSent()
        }
    }

    private val sessions by lazy {
        SessionHandler(Mockito.mock(ISessionStoreAsync::class.java), Mockito.mock(IQueueStoreAsync::class.java),
            ExternalBus(), Mockito.mock(MessageHandler::class.java), false).also { it.init(vertx, vertx.orCreateContext) }
    }

    private fun message(topic: String, peer: PeerForward? = null, peerSource: String? = peer?.sourceNode) = BrokerMessage(
        topicName = topic, payload = ByteArray(0), qosLevel = 0, isRetain = false, clientId = "test", peer = peer, peerSource = peerSource
    )

    private fun counts() = sessions.getMessageBusInCount() to sessions.getMessageBusOutCount()

    @Before
    fun setUp() = singleton.set(null, Mockito.mock(Monster::class.java)) // Not clustered

    @After
    fun tearDown() {
        singleton.set(null, previousMonster)
        vertx.close()
    }

    @Test
    fun `only sent messages count as bus output`() {
        sessions.publishMessage(message("filtered/x"))
        assertEquals(0L to 0L, counts())
        sessions.publishMessage(message("sent/x"))
        assertEquals(0L to 1L, counts())
    }

    @Test
    fun `received messages count once as bus input and not as output`() {
        sessions.receiveFromExternalBus(message("sent/x"))
        assertEquals(1L to 0L, counts())
        // Copies of a replica, as Zenoh and Kafka deliver them
        sessions.receiveFromExternalBus(message("sent/x", peerSource = "edge"))
        sessions.receiveFromExternalBus(message("sent/x", PeerForward("edge", "c")))
        assertEquals(3L to 0L, counts())
        // A replica from PeerLink itself
        sessions.publishMessage(message("filtered/x", PeerForward("edge", "c")))
        assertEquals(4L to 0L, counts())
    }
}
