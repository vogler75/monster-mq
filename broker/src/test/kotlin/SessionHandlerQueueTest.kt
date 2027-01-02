package at.rocworks

import at.rocworks.bus.EventBusAddresses
import at.rocworks.bus.IMessageBus
import at.rocworks.data.BrokerMessage
import at.rocworks.data.MqttSubscription
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import io.vertx.core.Context
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit

/** How the session handler writes messages, removals and subscriptions to the stores. */
class SessionHandlerQueueTest {
    private val vertx = Vertx.vertx()
    private val singleton = Monster::class.java.getDeclaredField("singleton").apply { isAccessible = true }
    private val previousMonster = singleton.get(null)

    // What the stores were asked to do. The results are changed by the tests
    private val writes = CopyOnWriteArrayList<List<String>>()
    private val removals = CopyOnWriteArrayList<String>()
    private val resets = CopyOnWriteArrayList<String>()
    private val subscriptions = ConcurrentHashMap.newKeySet<String>()
    private val contexts = ConcurrentHashMap.newKeySet<Context>()
    private val writtenAt = ConcurrentHashMap<String, Long>()
    @Volatile private var onWrite: (attempt: Int) -> Future<Void> = { Future.succeededFuture() }
    @Volatile private var onRemove: () -> Future<Void> = { Future.succeededFuture() }
    @Volatile private var onDelSubscriptions: () -> Future<Void> = { Future.succeededFuture() }

    private lateinit var handler: SessionHandler
    private lateinit var deploymentId: String

    @Before
    fun setUp() {
        singleton.set(null, Mockito.mock(Monster::class.java)) // Not clustered
        val sessionStore = Mockito.mock(ISessionStoreAsync::class.java) { call ->
            @Suppress("UNCHECKED_CAST")
            when (call.method.name) {
                "iterateAllSessions" -> {
                    (call.arguments[0] as (String, String, Boolean, Boolean) -> Unit)("client", "local", true, false)
                    Future.succeededFuture<Void>()
                }
                "iterateSubscriptions" -> {
                    (call.arguments[0] as (String, String, Int, Boolean, Int, Boolean, Int) -> Unit)("data/#", "client", 1, false, 0, false, 0)
                    Future.succeededFuture<Void>()
                }
                "addSubscriptions" -> {
                    (call.arguments[0] as List<MqttSubscription>).forEach { subscriptions.add(it.topicName) }
                    Future.succeededFuture<Void>()
                }
                "delSubscriptions" -> onDelSubscriptions().onSuccess {
                    (call.arguments[0] as List<MqttSubscription>).forEach { subscriptions.remove(it.topicName) }
                }
                "delClient" -> Future.succeededFuture<Void>()
                else -> Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }
        val queueStore = Mockito.mock(IQueueStoreAsync::class.java) { call ->
            @Suppress("UNCHECKED_CAST")
            when (call.method.name) {
                "enqueueMessages" -> {
                    val batch = (call.arguments[0] as List<Pair<BrokerMessage, List<String>>>).map { String(it.first.payload) }
                    batch.forEach { writtenAt.putIfAbsent(it, System.nanoTime()) }
                    contexts.add(Vertx.currentContext())
                    writes.add(batch)
                    onWrite(writes.size)
                }
                "removeMessages" -> onRemove().onSuccess { removals.addAll((call.arguments[0] as List<Pair<String, String>>).map { it.second }) }
                "resetInFlightMessages" -> Future.succeededFuture<Void>().also { resets.add("${call.arguments[0]} after ${removals.size}") }
                "deleteClientMessages" -> Future.succeededFuture<Void>()
                else -> Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }
        handler = SessionHandler(sessionStore, queueStore, Mockito.mock(IMessageBus::class.java), Mockito.mock(MessageHandler::class.java), true)
        deploymentId = vertx.deployVerticle(handler).join()
    }

    @After
    fun tearDown() {
        singleton.set(null, previousMonster)
        vertx.close()
    }

    private fun <T> Future<T>.join(): T = toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)

    private fun await(what: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (!condition()) { assertTrue("Timeout waiting for $what", System.nanoTime() < deadline); Thread.sleep(2) }
    }

    private fun publish(text: String) =
        handler.publishMessage(BrokerMessage(topicName = "data/a", payload = text.toByteArray(), qosLevel = 1, isRetain = false, clientId = "publisher"))

    @Test
    fun `idle queues do not delay messages`() {
        val publishedAt = (1..20).associate { n ->
            Thread.sleep(37) // At different moments of any fixed interval
            "$n" to System.nanoTime().also { publish("$n") }
        }
        await("the messages") { writtenAt.size == 20 }
        val delays = publishedAt.map { (text, time) -> TimeUnit.NANOSECONDS.toMillis(writtenAt[text]!! - time) }.sorted()
        assertTrue("Delays in ms: $delays", delays[10] < 30)
    }

    @Test
    fun `a failed batch is repeated before the next one`() {
        val first = Promise.promise<Void>()
        onWrite = { attempt ->
            when (attempt) {
                1 -> first.future()
                2 -> throw IllegalStateException("An exception of the store")
                3 -> Future.failedFuture("No database")
                else -> Future.succeededFuture()
            }
        }
        publish("1")
        await("the first write") { writes.size == 1 }
        (2..100).forEach { publish("$it") }
        Thread.sleep(300)
        assertEquals("No second write at the same time", 1, writes.size)
        first.fail("No database")

        await("all messages") { writes.drop(3).flatten().size == 100 }
        assertEquals(List(4) { listOf("1") }, writes.take(4))
        assertEquals((1..100).map { "$it" }, writes.drop(3).flatten())
    }

    @Test
    fun `a queue that cannot be written does not stop the others`() {
        onWrite = { Promise.promise<Void>().future() }
        publish("1")
        await("the write") { writes.size == 1 }
        handler.removeMessage("client", "other")
        handler.registerMessageListener("listener", listOf("x/#")) {}
        await("the removal and the subscription") { removals.contains("other") && subscriptions.contains("x/#") }
    }

    @Test
    fun `a subscription that replaces a removed one stays`() {
        handler.registerMessageListener("listener", listOf("x/#")) {}
        await("the subscription") { subscriptions.contains("x/#") }

        val removal = Promise.promise<Void>()
        var removalCalls = 0
        onDelSubscriptions = { if (++removalCalls == 1) removal.future() else Future.succeededFuture() }
        handler.unregisterMessageListener("listener")
        await("the removal") { removalCalls == 1 }
        handler.registerMessageListener("listener", listOf("x/#", "y/#")) {}
        Thread.sleep(300)
        removal.fail("No database")

        await("the other subscription") { subscriptions.contains("y/#") && removalCalls > 1 }
        Thread.sleep(300)
        assertEquals(setOf("x/#", "y/#"), subscriptions.toSet())
    }

    @Test
    fun `of several changes of a subscription the last one counts`() {
        for (round in 1..30) {
            handler.registerMessageListener("listener", listOf("kept/$round", "gone/$round")) {}
            handler.unregisterMessageListener("listener")
            handler.registerMessageListener("listener", listOf("kept/$round")) {}
        }
        handler.registerMessageListener("end", listOf("end")) {}
        await("the last change") { subscriptions.contains("end") }
        Thread.sleep(300)
        assertEquals((1..30).map { "kept/$it" }.toSet() + "end", subscriptions.toSet())
    }

    @Test
    fun `messages of a deleted session are not written later`() {
        val first = Promise.promise<Void>()
        onWrite = { attempt -> if (attempt == 1) first.future() else Future.succeededFuture() }
        publish("1")
        await("the first write") { writes.size == 1 }
        publish("2")
        handler.delClient("client").join()
        first.fail("No database")
        Thread.sleep(500)
        assertEquals(listOf(listOf("1")), writes)
    }

    @Test
    fun `another node gets a client when its removals are written`() {
        val removal = Promise.promise<Void>()
        onRemove = { removal.future() }
        handler.removeMessage("client", "1")
        handler.removeMessage("client", "2")
        val released = vertx.eventBus().request<Boolean>(EventBusAddresses.Node.releaseClient("local"), "client")
        Thread.sleep(300)
        assertEquals(emptyList<String>(), resets)
        removal.complete()
        assertTrue(released.join().body())
        assertEquals(listOf("client after 2"), resets)
    }

    @Test
    fun `the client is told after the write on the context of the handler`() {
        val (written, triggered) = Promise.promise<Void>() to Promise.promise<Boolean>()
        onWrite = { written.future() }
        vertx.eventBus().consumer<String>(EventBusAddresses.Client.queueTrigger("client")) { triggered.tryComplete(written.future().isComplete) }
        publish("1")
        await("the write") { writes.size == 1 }
        Thread.sleep(100)
        written.complete()
        assertTrue(triggered.future().join())
        assertEquals(1, contexts.size)
        assertNotNull(contexts.first())
        assertTrue(contexts.first().isEventLoopContext)
    }

    @Test
    fun `accepted messages are written when the handler stops`() {
        val first = Promise.promise<Void>()
        onWrite = { attempt -> if (attempt == 1) first.future() else Future.succeededFuture() }
        (1..50).forEach { publish("$it") }
        await("the first write") { writes.size == 1 }
        vertx.undeploy(deploymentId).join()
        first.complete()
        await("all messages") { writes.flatten().size == 50 }
        assertEquals((1..50).map { "$it" }, writes.flatten())
    }
}
