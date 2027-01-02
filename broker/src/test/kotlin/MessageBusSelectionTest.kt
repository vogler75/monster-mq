package at.rocworks

import at.rocworks.bus.IMessageBus
import at.rocworks.bus.MessageBusKafka
import at.rocworks.bus.MessageBusVertx
import at.rocworks.bus.MessageBusZenoh
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class MessageBusSelectionTest {
    private val zenoh = JsonObject().put("Enabled", true)
    private val kafka = JsonObject().put("Servers", "127.0.0.1:1").put("Bus", JsonObject().put("Enabled", true))

    private fun assertBus(expected: Class<out IMessageBus>, config: JsonObject) =
        assertEquals(expected, Monster.createMessageBus(config.put("NodeName", "a"))::class.java)

    @Test
    fun `the feature flag switches Zenoh off`() {
        fun features(enabled: Boolean) = JsonObject().put("Zenoh", enabled)
        assertBus(MessageBusZenoh::class.java, JsonObject().put("Zenoh", zenoh))
        assertBus(MessageBusZenoh::class.java, JsonObject().put("Zenoh", zenoh).put("Features", features(true)))
        assertBus(MessageBusVertx::class.java, JsonObject().put("Zenoh", zenoh).put("Features", features(false)))
        // A disabled Zenoh is no conflict
        assertBus(MessageBusKafka::class.java, JsonObject().put("Zenoh", zenoh).put("Kafka", kafka).put("Features", features(false)))
    }

    @Test
    fun `Zenoh and the Kafka bus exclude each other`() {
        val error = assertThrows(IllegalArgumentException::class.java) {
            Monster.createMessageBus(JsonObject().put("Zenoh", zenoh).put("Kafka", kafka))
        }
        assertTrue(error.message, error.message!!.contains("simultaneously"))
    }

    @Test
    fun `features are enabled by default except virtual topic trees`() {
        val features = Monster.configuredFeatures(JsonObject().put("Features", JsonObject().put("Hmi", false)))
        assertEquals(Features.all.toSet() - Features.Hmi - Features.VirtualTopicTrees, features)
    }
}
