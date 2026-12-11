package at.rocworks.agents

import dev.langchain4j.data.message.UserMessage
import org.junit.Assert.*
import org.junit.Test

class AgentModelInvocationTest {
    @Test
    fun decisionModelUsesAgentOverrideThenProviderThenDefault() {
        assertEquals("agent-model", resolveDecisionModel("agent-model", "provider-model"))
        assertEquals("provider-model", resolveDecisionModel(null, "provider-model"))
        assertEquals("provider-model", resolveDecisionModel(" ", "provider-model"))
        assertEquals(DEFAULT_DECISION_MODEL, resolveDecisionModel(null, " "))
    }

    @Test
    fun genericInvalidArgumentDoesNotClearPersistedHistoryOrRetry() {
        val persistence = InMemoryChatMemoryPersistence()
        val session = "agent:session"
        val memory = TurnAwareChatMemory(session, chatMemoryStore = MonsterChatMemoryStore(persistence))
        val prior = UserMessage.from("A valid previous turn")
        memory.add(prior)
        val error = IllegalArgumentException("INVALID_ARGUMENT: invalid tool schema")
        var attempts = 0
        assertSame(error, assertThrows(IllegalArgumentException::class.java) {
            retryInvalidChatTurn(onInvalidTurn = { memory.clear() }) {
                attempts++
                throw error
            }
        })
        assertEquals(1, attempts)
        assertEquals(listOf(prior), MonsterChatMemoryStore(persistence).getMessages(session))
    }

    @Test
    fun wrappedTurnOrderingErrorClearsAndRetriesOnlyOnce() {
        val error = IllegalStateException("Provider failed", IllegalArgumentException(
            "INVALID_ARGUMENT: function response turn must follow a function call turn"))
        var cleared = 0
        var attempts = 0
        assertSame(error, assertThrows(IllegalStateException::class.java) {
            retryInvalidChatTurn(onInvalidTurn = { cleared++ }) {
                attempts++
                throw error
            }
        })
        assertEquals(2, attempts)
        assertEquals(1, cleared)
    }
}
