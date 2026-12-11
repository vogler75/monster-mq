package at.rocworks.agents

import dev.langchain4j.agent.tool.ToolExecutionRequest
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.ToolExecutionResultMessage
import dev.langchain4j.data.message.UserMessage
import at.rocworks.stores.sqlite.SQLiteVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicBoolean

class MonsterChatMemoryStoreTest {

    @Test
    fun testInMemoryPersistenceAndRestore() {
        val persistence = InMemoryChatMemoryPersistence()
        val store1 = MonsterChatMemoryStore(persistence)

        val toolReq = ToolExecutionRequest.builder().id("call_1").name("read").arguments("{}").build()
        val messages = listOf(
            UserMessage.from("Read value"),
            AiMessage.from(listOf(toolReq)),
            ToolExecutionResultMessage.from("call_1", "read", "42"),
            AiMessage.from("Value is 42")
        )

        // Save in store 1
        store1.updateMessages("agent-a:session-1", messages)

        // Create a completely new store instance backed by the same persistence
        val store2 = MonsterChatMemoryStore(persistence)
        val restored = store2.getMessages("agent-a:session-1")

        assertEquals(4, restored.size)
        assertTrue(restored[0] is UserMessage)
        assertEquals("Read value", (restored[0] as UserMessage).singleText())
        assertTrue(restored[1] is AiMessage)
        assertTrue(restored[2] is ToolExecutionResultMessage)
        assertEquals("42", (restored[2] as ToolExecutionResultMessage).text())
        assertTrue(restored[3] is AiMessage)
    }

    @Test
    fun testSessionPartitioning() {
        val persistence = InMemoryChatMemoryPersistence()
        val store = MonsterChatMemoryStore(persistence)

        store.updateMessages("agent-a:session-1", listOf(UserMessage.from("Session 1 Msg")))
        store.updateMessages("agent-a:session-2", listOf(UserMessage.from("Session 2 Msg")))

        val s1 = store.getMessages("agent-a:session-1")
        val s2 = store.getMessages("agent-a:session-2")

        assertEquals(1, s1.size)
        assertEquals("Session 1 Msg", (s1[0] as UserMessage).singleText())
        assertEquals(1, s2.size)
        assertEquals("Session 2 Msg", (s2[0] as UserMessage).singleText())
    }

    @Test
    fun testDeleteMessages() {
        val persistence = InMemoryChatMemoryPersistence()
        val store = MonsterChatMemoryStore(persistence)

        store.updateMessages("agent-a:session-1", listOf(UserMessage.from("Hello")))
        assertEquals(1, store.getMessages("agent-a:session-1").size)

        store.deleteMessages("agent-a:session-1")
        assertEquals(0, store.getMessages("agent-a:session-1").size)
    }

    @Test
    fun initializationWaitsForBackendAndClosesItOnFailure() {
        val vertx = Vertx.vertx()
        val gate = Promise.promise<Boolean>()
        val entered = CountDownLatch(1)
        val closed = AtomicBoolean()
        val persistence = object : IChatMemoryPersistence by InMemoryChatMemoryPersistence() {
            override fun init(vertx: Vertx?): Future<Boolean> {
                entered.countDown()
                return gate.future()
            }
            override fun close() { closed.set(true) }
        }
        try {
            val store = MonsterChatMemoryStore.initialize(persistence, vertx)
            assertTrue(entered.await(5, SECONDS))
            assertFalse(store.isComplete)
            gate.complete(false)
            assertThrows(ExecutionException::class.java) { store.awaitTest() }
            assertTrue(closed.get())
        } finally {
            vertx.close().awaitTest()
        }
    }

    @Test
    fun sqliteIsReadyForFirstWriteAndPurgesOnlyTheDeletedAgentsSessions() {
        val vertx = Vertx.vertx()
        val directory = Files.createTempDirectory("monstermq-chat-memory").toFile()
        val config = JsonObject().put("SQLite", JsonObject().put("Path", directory.absolutePath))
        try {
            vertx.deployVerticle(SQLiteVerticle()).awaitTest()
            val first = MonsterChatMemoryStore.acquire("SQLITE", config, vertx)
            val second = MonsterChatMemoryStore.acquire("SQLITE", config, vertx)
            val store = first.awaitTest()
            assertSame(store, second.awaitTest())
            val message = listOf(UserMessage.from("persist me"))
            listOf("alpha:1", "alpha:2", "alpha-other:1").forEach { store.updateMessages(it, message) }
            MonsterChatMemoryStore.release(store, vertx).awaitTest()
            MonsterChatMemoryStore.release(store, vertx).awaitTest()

            val reopened = MonsterChatMemoryStore.create("SQLITE", config, vertx).awaitTest()
            assertEquals(message, reopened.getMessages("alpha:1"))
            reopened.deleteAgentMessages("alpha", Instant.now(), vertx).awaitTest()
            assertTrue(reopened.getMessages("alpha:1").isEmpty())
            assertTrue(reopened.getMessages("alpha:2").isEmpty())
            assertEquals(message, reopened.getMessages("alpha-other:1"))
            reopened.close()
        } finally {
            vertx.close().awaitTest()
            directory.deleteRecursively()
        }
    }

    private fun <T> Future<T>.awaitTest(): T = toCompletionStage().toCompletableFuture().get(6, SECONDS)

}
