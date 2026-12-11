package at.rocworks.agents

import io.vertx.core.json.JsonObject
import org.junit.Assert.*
import org.junit.Test

class AgentMqttTelemetryTest {
    @Test
    fun debugPayloadsAreLazyAndOptInWhileLogsStillPublish() {
        val published = mutableListOf<Pair<String, String>>()
        fun telemetry(enabled: Boolean) = AgentMqttTelemetry("demo", { "a2a/v1/org/site/agents/demo/$it" }, enabled) { topic, payload ->
            published.add(topic to payload)
        }
        val default = telemetry(false)
        default.debug("input") { error("Do not construct a prompt dump when disabled") }
        default.log("logs/llm", JsonObject().put("messageCount", 2))
        assertEquals(listOf("a2a/v1/org/site/agents/demo/logs/llm" to "{\"messageCount\":2}"), published)
        published.clear()
        var builds = 0
        telemetry(true).debug("input") { builds++; JsonObject().put("message", "debug data") }
        assertEquals(1, builds)
        assertEquals(listOf("agents/demo/debug/input", "a2a/v1/org/site/agents/demo/debug/input"), published.map { it.first })
        assertEquals(published[0].second, published[1].second)
    }
}
