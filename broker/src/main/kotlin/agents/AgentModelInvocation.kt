package at.rocworks.agents

internal const val DEFAULT_DECISION_MODEL = "typesafe/jev-1.13"

internal fun resolveDecisionModel(agentModel: String?, providerModel: String?): String =
    agentModel?.takeIf { it.isNotBlank() }
        ?: providerModel?.takeIf { it.isNotBlank() }
        ?: DEFAULT_DECISION_MODEL

/** Some providers (e.g. Gemini) reject tool turns in the wrong order. Retry those errors only. */
internal fun <T> retryInvalidChatTurn(onInvalidTurn: (Exception) -> Unit, invoke: () -> T): T {
    try {
        return invoke()
    } catch (error: Exception) {
        val knownTurnError = generateSequence(error as Throwable) { it.cause }.any { cause ->
            val message = cause.message.orEmpty()
            message.contains("function call turn", ignoreCase = true) ||
                message.contains("function response turn", ignoreCase = true)
        }
        if (!knownTurnError) throw error
        onInvalidTurn(error)
        return invoke()
    }
}
