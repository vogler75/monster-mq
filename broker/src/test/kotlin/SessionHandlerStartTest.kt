package at.rocworks

import at.rocworks.bus.IMessageBus
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito
import java.util.concurrent.CountDownLatch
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

    @Test
    fun `no message of the external bus arrives before the persistent sessions are loaded`() {
        val (isLoading, sessions) = CountDownLatch(1) to Promise.promise<Void>()
        val store = Mockito.mock(ISessionStoreAsync::class.java) { call ->
            when (call.method.name) {
                "iterateAllSessions" -> sessions.future().also { isLoading.countDown() }
                "iterateSubscriptions" -> Future.succeededFuture<Void>()
                else -> Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }
        val bus = ExternalBus()
        val start = vertx.deployVerticle(SessionHandler(store, Mockito.mock(IQueueStoreAsync::class.java), bus, Mockito.mock(MessageHandler::class.java), false))

        assertTrue(isLoading.await(10, TimeUnit.SECONDS))
        assertFalse(bus.isSubscribed.await(300, TimeUnit.MILLISECONDS))
        sessions.complete()
        start.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)
        assertTrue(bus.isSubscribed.await(10, TimeUnit.SECONDS))
    }
}
