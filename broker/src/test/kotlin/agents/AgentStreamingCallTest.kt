package at.rocworks.agents

import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.memory.chat.MessageWindowChatMemory
import dev.langchain4j.model.chat.StreamingChatModel
import dev.langchain4j.model.chat.request.ChatRequest
import dev.langchain4j.model.chat.response.ChatResponse
import dev.langchain4j.model.chat.response.PartialResponse
import dev.langchain4j.model.chat.response.PartialResponseContext
import dev.langchain4j.model.chat.response.StreamingHandle
import dev.langchain4j.model.chat.response.StreamingChatResponseHandler
import dev.langchain4j.service.AiServices
import org.junit.Assert.*
import org.junit.Test
import java.util.concurrent.TimeoutException

class AgentStreamingCallTest {
    private data class Chunk(val seq: Long, val token: String, val done: Boolean, val error: String?)

    @Test
    fun successfulStreamPublishesOneTerminalChunk() {
        val chunks = mutableListOf<Chunk>()
        val call = AgentStreamingCall(1) { seq, token, done, error -> chunks.add(Chunk(seq, token, done, error)) }
        val model = FakeModel {
            emit("one")
            emit(" two")
            finish()
        }
        assertEquals("complete", call.run(model.stream(), {}, {}).aiMessage().text())
        model.emit("late")
        assertEquals(listOf(Chunk(0, "one", false, null), Chunk(1, " two", false, null), Chunk(2, "", true, null)), chunks)
        assertFalse(model.handle.isCancelled)
    }

    @Test(timeout = 5000)
    fun stalledStreamTimesOutCancelsAndSuppressesLateCallbacks() {
        val chunks = mutableListOf<Chunk>()
        val call = AgentStreamingCall(1) { seq, token, done, error -> chunks.add(Chunk(seq, token, done, error)) }
        val model = FakeModel { emit("partial") }
        val failure = assertThrows(TimeoutException::class.java) { call.run(model.stream(), {}, {}) }
        assertTrue(model.handle.isCancelled)
        val lateHandle = Handle()
        model.emit("late", lateHandle)
        model.finish()
        assertTrue(lateHandle.isCancelled)
        assertEquals(listOf(Chunk(0, "partial", false, null), Chunk(1, "", true, failure.message)), chunks)
    }

    private class Handle : StreamingHandle {
        private var cancelled = false
        override fun isCancelled() = cancelled
        override fun cancel() { cancelled = true }
    }

    private class FakeModel(private val onStart: FakeModel.() -> Unit) : StreamingChatModel {
        val handle = Handle()
        private lateinit var handler: StreamingChatResponseHandler
        fun emit(token: String, handle: Handle = this.handle) =
            handler.onPartialResponse(PartialResponse(token), PartialResponseContext(handle))
        fun finish() = handler.onCompleteResponse(ChatResponse.builder().aiMessage(AiMessage.from("complete")).build())

        fun stream() = AiServices.builder(AgentExecutor.AgentStreamingAiService::class.java)
            .streamingChatModel(this)
            .chatMemoryProvider { MessageWindowChatMemory.withMaxMessages(8) }
            .build().chat("test-session", "test prompt")

        override fun doChat(chatRequest: ChatRequest, handler: StreamingChatResponseHandler) {
            this.handler = handler
            onStart()
        }
    }
}
