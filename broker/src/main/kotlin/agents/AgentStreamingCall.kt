package at.rocworks.agents

import dev.langchain4j.model.chat.response.ChatResponse
import dev.langchain4j.model.chat.response.StreamingHandle
import dev.langchain4j.service.TokenStream
import dev.langchain4j.service.tool.ToolExecution
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/** Bridges LangChain4j callbacks to the agent worker without letting a late callback publish after done. */
internal class AgentStreamingCall(
    private val timeoutSeconds: Long,
    private val publishChunk: (sequence: Long, token: String, done: Boolean, error: String?) -> Unit
) {
    private val lock = Any()
    private val completion = CompletableFuture<ChatResponse>()
    private var sequence = 0L
    private var closed = false
    private var cancelLateHandles = false
    private var currentHandle: StreamingHandle? = null

    fun run(
        stream: TokenStream,
        beforeTool: (dev.langchain4j.agent.tool.ToolExecutionRequest) -> Unit,
        afterTool: (ToolExecution) -> Unit
    ): ChatResponse {
        val start = System.nanoTime()
        val timeout = timeoutSeconds.coerceAtLeast(1)
        var failure: Throwable? = null
        try {
            stream.onPartialResponseWithContext { response, ctx ->
                onStreamingEvent(ctx.streamingHandle()) { publishChunk(sequence++, response.text(), false, null) }
            }.onPartialThinkingWithContext { _, ctx -> onStreamingEvent(ctx.streamingHandle()) {} }
                .onPartialToolCallWithContext { _, ctx -> onStreamingEvent(ctx.streamingHandle()) {} }
                .beforeToolExecution { execution -> onActive { beforeTool(execution.request()) } }
                .onToolExecuted { execution -> onActive { afterTool(execution) } }
                .onCompleteResponse { response -> onActive { completion.complete(response) } }
                .onError { error -> onActive { completion.completeExceptionally(error) } }
                .start()
            val timeLeft = TimeUnit.SECONDS.toNanos(timeout) - (System.nanoTime() - start)
            return completion.get(timeLeft, TimeUnit.NANOSECONDS)
        } catch (_: TimeoutException) {
            val error = TimeoutException("LLM stream timed out after $timeout seconds")
            failure = error
            throw error
        } catch (e: ExecutionException) {
            val error = e.cause ?: e
            failure = error
            throw error
        } catch (e: Exception) {
            failure = e
            throw e
        } finally {
            val handle = synchronized(lock) {
                closed = true
                cancelLateHandles = failure != null && !completion.isDone
                publishChunk(sequence++, "", true, failure?.let { it.message ?: it.javaClass.simpleName })
                currentHandle.takeIf { cancelLateHandles }
            }
            cancel(handle)
        }
    }

    private fun onActive(action: () -> Unit) = synchronized(lock) {
        if (!closed && !completion.isDone) action()
    }

    private fun onStreamingEvent(handle: StreamingHandle, action: () -> Unit) {
        val cancel = synchronized(lock) {
            if (closed || completion.isDone) cancelLateHandles
            else {
                currentHandle = handle
                action()
                false
            }
        }
        if (cancel) cancel(handle)
    }

    private fun cancel(handle: StreamingHandle?) {
        // Some providers only supply a handle once the first event arrives.
        // Cancellation is best effort; the closed flag is what suppresses all late publications.
        runCatching { handle?.cancel() }
    }
}
