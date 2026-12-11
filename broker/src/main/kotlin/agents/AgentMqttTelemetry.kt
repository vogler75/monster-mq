package at.rocworks.agents

import io.vertx.core.json.JsonObject

/** Routine metadata stays on the A2A logs; full debug payloads must be explicitly enabled. */
internal class AgentMqttTelemetry(
    private val agentName: String,
    private val agentTopic: (String) -> String,
    val debugPayloads: Boolean,
    private val publish: (String, String) -> Unit
) {
    fun log(subtopic: String, data: JsonObject) = publish(agentTopic(subtopic), data.encode())

    fun debug(type: String, buildPayload: () -> JsonObject) {
        if (!debugPayloads) return
        val payload = buildPayload().encode()
        publish("agents/$agentName/debug/$type", payload)
        publish(agentTopic("debug/$type"), payload)
    }
}
