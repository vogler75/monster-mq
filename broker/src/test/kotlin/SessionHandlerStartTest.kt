package at.rocworks

import at.rocworks.bus.IMessageBus
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.peerlink.PeerLinkManager
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito
import java.net.BindException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

class SessionHandlerStartTest {
    private val vertx = Vertx.vertx()
    private val singleton = Monster::class.java.getDeclaredField("singleton").apply { isAccessible = true }
    private val previousMonster = singleton.get(null)

    private class ExternalBus : IMessageBus {
        val isSubscribed = CountDownLatch(1)
        override val isExternalTransport = true
        override fun publishMessageToBus(message: BrokerMessage, onSent: () -> Unit) {}
        override fun subscribeToMessageBus(callback: (BrokerMessage) -> Unit): Future<Void> {
            isSubscribed.countDown()
            return Future.succeededFuture()
        }
    }

    @Before
    fun setUp() = singleton.set(null, Mockito.mock(Monster::class.java)) // Not clustered

    @After
    fun tearDown() {
        singleton.set(null, previousMonster)
        vertx.close()
    }

    private fun start(bus: ExternalBus, sessions: Future<Void>, onLoading: () -> Unit = {}, startPeerLink: () -> Unit): Future<String> {
        val store = Mockito.mock(ISessionStoreAsync::class.java) { call ->
            when (call.method.name) {
                "iterateAllSessions" -> sessions.also { onLoading() }
                "iterateSubscriptions" -> Future.succeededFuture<Void>()
                else -> Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }
        val handler = SessionHandler(store, Mockito.mock(IQueueStoreAsync::class.java), bus, Mockito.mock(MessageHandler::class.java), false)
        handler.peerLinkManager = Mockito.mock(PeerLinkManager::class.java) { call ->
            if (call.method.name == "start") startPeerLink()
            Mockito.RETURNS_DEFAULTS.answer(call)
        }
        return vertx.deployVerticle(handler)
    }

    private fun <T> Future<T>.join(): T = toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)

    @Test
    fun `no message of another broker arrives before the persistent sessions are loaded`() {
        val (isLoading, isPeerLinkStarted) = List(2) { CountDownLatch(1) }
        val (bus, sessions) = ExternalBus() to Promise.promise<Void>()
        val start = start(bus, sessions.future(), isLoading::countDown, isPeerLinkStarted::countDown)

        assertTrue(isLoading.await(10, TimeUnit.SECONDS))
        assertFalse(bus.isSubscribed.await(300, TimeUnit.MILLISECONDS))
        assertEquals(1, isPeerLinkStarted.count)
        sessions.complete()
        start.join()
        assertTrue(bus.isSubscribed.await(10, TimeUnit.SECONDS))
        assertEquals(0, isPeerLinkStarted.count)
    }

    @Test
    fun `the broker does not run without PeerLink if that cannot start`() {
        val start = start(ExternalBus(), Future.succeededFuture()) { throw BindException("Address already in use") }
        val error = assertThrows(ExecutionException::class.java) { start.join() }
        assertEquals("Unable to start PeerLink: Address already in use", error.cause!!.message)
    }
}
