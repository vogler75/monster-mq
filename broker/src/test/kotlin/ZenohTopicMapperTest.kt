package at.rocworks

import at.rocworks.bus.ZenohTopicMapper
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import io.zenoh.keyexpr.KeyExpr
import kotlin.random.Random

class ZenohTopicMapperTest {
    @Test
    fun `mqtt wildcards map to zenoh key expressions`() {
        assertEquals("demo/example/**", ZenohTopicMapper.subscriptionKey("demo/example", "#"))
        assertEquals(
            "demo/example/devices/*/status",
            ZenohTopicMapper.subscriptionKey("demo/example/", "devices/+/status")
        )
        assertEquals(
            "demo/example/factory/**",
            ZenohTopicMapper.subscriptionKey("demo/example", "factory/#")
        )
    }

    @Test
    fun `invalid mqtt wildcard placement is rejected`() {
        assertThrows(IllegalArgumentException::class.java) {
            ZenohTopicMapper.subscriptionKey("demo", "factory/#/status")
        }
        assertThrows(IllegalArgumentException::class.java) {
            ZenohTopicMapper.subscriptionKey("demo", "devices/device+/status")
        }
    }

    @Test
    fun `filters covered by a broader filter are removed`() {
        assertEquals(
            listOf("factory/#", "devices/+/status"),
            ZenohTopicMapper.minimalFilters(
                listOf("factory/#", "factory/+/status", "factory/line1/value", "devices/+/status")
            )
        )
        assertEquals(listOf("#"), ZenohTopicMapper.minimalFilters(listOf("factory/#", "#", "devices/+")))
        assertTrue(ZenohTopicMapper.minimalFilters(emptyList()).isEmpty())
    }

    @Test
    fun `mapToZenohKey handles localPrefix translation`() {
        // Without localPrefix
        assertEquals("monstermq/mqtt/sensors/temp", ZenohTopicMapper.mapToZenohKey("sensors/temp", "", "monstermq/mqtt"))
        assertEquals("monstermq/mqtt/sensors/temp", ZenohTopicMapper.mapToZenohKey("sensors/temp", "", "monstermq/mqtt/"))

        // With localPrefix
        assertEquals("monstermq/mqtt/sensors/temp", ZenohTopicMapper.mapToZenohKey("data/zenoh/sensors/temp", "data/zenoh", "monstermq/mqtt"))
        assertEquals("monstermq/mqtt/sensors/temp", ZenohTopicMapper.mapToZenohKey("data/zenoh/sensors/temp", "data/zenoh/", "monstermq/mqtt/"))
        
        // Mismatch localPrefix should return null
        assertNull(ZenohTopicMapper.mapToZenohKey("sensors/temp", "data/zenoh", "monstermq/mqtt"))
    }

    @Test
    fun `mapToMqttTopic handles localPrefix translation`() {
        // Without localPrefix
        assertEquals("sensors/temp", ZenohTopicMapper.mapToMqttTopic("monstermq/mqtt/sensors/temp", "", "monstermq/mqtt"))

        // With localPrefix
        assertEquals("data/zenoh/sensors/temp", ZenohTopicMapper.mapToMqttTopic("monstermq/mqtt/sensors/temp", "data/zenoh", "monstermq/mqtt"))
        
        // Mismatch remote prefix should return null
        assertNull(ZenohTopicMapper.mapToMqttTopic("other/prefix/sensors/temp", "data/zenoh", "monstermq/mqtt"))
    }

    @Test
    fun `subscriptionKey handles localPrefix translation`() {
        // Without localPrefix
        assertEquals("monstermq/mqtt/sensors/**", ZenohTopicMapper.subscriptionKey("sensors/#", "", "monstermq/mqtt"))

        // With localPrefix
        assertEquals("monstermq/mqtt/sensors/**", ZenohTopicMapper.subscriptionKey("data/zenoh/sensors/#", "data/zenoh", "monstermq/mqtt"))
        assertEquals("monstermq/mqtt/**", ZenohTopicMapper.subscriptionKey("#", "data/zenoh", "monstermq/mqtt"))
        
        // Mismatch local prefix should return null
        assertNull(ZenohTopicMapper.subscriptionKey("sensors/#", "data/zenoh", "monstermq/mqtt"))
    }

    @Test
    fun `empty remotePrefix mappings`() {
        // Map to Zenoh key with empty remote prefix
        assertEquals("sensors/temp", ZenohTopicMapper.mapToZenohKey("sensors/temp", "", ""))
        assertEquals("sensors/temp", ZenohTopicMapper.mapToZenohKey("data/zenoh/sensors/temp", "data/zenoh", ""))

        // Map back to MQTT topic with empty remote prefix
        assertEquals("sensors/temp", ZenohTopicMapper.mapToMqttTopic("sensors/temp", "", ""))
        assertEquals("data/zenoh/sensors/temp", ZenohTopicMapper.mapToMqttTopic("sensors/temp", "data/zenoh", ""))

        // Subscription key with empty remote prefix
        assertEquals("sensors/**", ZenohTopicMapper.subscriptionKey("sensors/#", "", ""))
        assertEquals("sensors/**", ZenohTopicMapper.subscriptionKey("data/zenoh/sensors/#", "data/zenoh", ""))
        assertEquals("**", ZenohTopicMapper.subscriptionKey("#", "", ""))
    }

    @Test
    fun `query expressions map to mqtt filters`() {
        fun map(key: String, localPrefix: String = "") = ZenohTopicMapper.mapQueryToMqttFilter(key, localPrefix, "monstermq/mqtt")

        assertEquals("sensors/#", map("monstermq/mqtt/sensors/**"))
        assertEquals("data/zenoh/sensors/+/temp", map("monstermq/mqtt/sensors/*/temp", "data/zenoh"))
        assertEquals("/a*/+", map("monstermq/mqtt/%00/a%2A/*"))
        // A literal + in a query must not turn into an MQTT wildcard
        assertNull(map("monstermq/mqtt/sensors/+/temp"))
        assertNull(map("other/**"))
    }

    @Test
    fun `sample keys with wildcards are not mapped to a topic`() {
        listOf("a/*", "a/**", "a/b$*", "p/+/q", "p/x+", "%00").forEach { key ->
            assertNull(key, ZenohTopicMapper.mapToMqttTopic("r/$key", "", "r"))
        }
        listOf("a/+", "a/#", "").forEach { assertNull(it, ZenohTopicMapper.mapToZenohKey(it, "", "r")) }
    }

    @Test
    fun `prefixes match complete levels only`() {
        assertNull(ZenohTopicMapper.mapToZenohKey("data/zenoh/secret", "data/zen", "r"))
        assertNull(ZenohTopicMapper.mapToMqttTopic("root/x", "data", "ro"))
        assertNull(ZenohTopicMapper.mapQueryToMqttFilter("root/**", "data", "ro"))
        assertNull(ZenohTopicMapper.subscriptionKey("data/zenoh/#", "data/zen", "r"))

        // The prefix itself is the root of the mounted tree
        assertEquals("r", ZenohTopicMapper.mapToZenohKey("data/zen", "data/zen", "r"))
        assertEquals("data/zen", ZenohTopicMapper.mapToMqttTopic("r", "data/zen", "r"))
        assertNull(ZenohTopicMapper.mapToZenohKey("data/zen", "data/zen", ""))
        assertNull(ZenohTopicMapper.mapToMqttTopic("r", "", "r"))
    }

    @Test
    fun `allow filters are intersected with the local prefix`() {
        fun restrict(filter: String, prefix: String = "data/zenoh") = ZenohTopicMapper.restrictToPrefix(filter, prefix)

        listOf("#", "data/#", "+/#", "+/zenoh/#", "data/+/#", "data/zenoh/#", "+/+/#").forEach {
            assertEquals(it, "data/zenoh/#", restrict(it))
        }
        assertEquals("data/zenoh/+/x", restrict("+/+/+/x"))
        assertEquals("data/zenoh/a/#", restrict("+/zenoh/a/#"))
        assertEquals("data/zenoh", restrict("data/+"))
        assertEquals("data/zenoh/", restrict("data/zenoh/"))
        listOf("+", "data", "other/#", "+/other/#", "data/zen/#", "/data/zenoh/#").forEach { assertNull(it, restrict(it)) }

        // First-level wildcards do not match topics starting with $
        assertNull(restrict("#", "\$SYS"))
        assertNull(restrict("+/a", "\$SYS"))
        assertEquals("\$SYS/#", restrict("\$SYS/#", "\$SYS"))
        assertThrows(IllegalArgumentException::class.java) { restrict("#/data") }

        assertEquals("r/**", ZenohTopicMapper.subscriptionKey("data/#", "data/zenoh", "r"))
        assertEquals("r/*/x", ZenohTopicMapper.subscriptionKey("+/zenoh/+/x", "data/zenoh", "r"))
        assertEquals("r", ZenohTopicMapper.subscriptionKey("data/+", "data/zenoh", "r"))
        assertNull(ZenohTopicMapper.subscriptionKey("data/+", "data/zenoh", ""))
    }

    @Test
    fun `special topics are encoded and ordinary topics stay unchanged`() {
        mapOf(
            "/lead/x" to "%00/lead/x",
            "trail/x/" to "trail/x/%00",
            "dbl//x" to "dbl/%00/x",
            "/" to "%00/%00",
            "q?x/y" to "q%3Fx/y",
            "price\$/x" to "price%24/x",
            "star*/*" to "star%2A/%2A",
            "@meta/a@b" to "%40meta/a@b",
            "%24/%00/%40" to "%2524/%2500/%2540",
            "\uD83D\uDE00/x" to "%F0%9F%98%80/x",
            "humidity %/a%20b/100%25" to "humidity %/a%20b/100%2525",
            "a b/\u00e4:;,[x]{y}=&|\"'!~" to "a b/\u00e4:;,[x]{y}=&|\"'!~",
        ).forEach { (topic, key) ->
            assertEquals("r/$key", ZenohTopicMapper.mapToZenohKey(topic, "", "r"))
            assertEquals(topic, ZenohTopicMapper.mapToMqttTopic("r/$key", "", "r"))
            assertEquals("r/$key/**", ZenohTopicMapper.subscriptionKey("$topic/#", "", "r"))
            assertEquals("$topic/#", ZenohTopicMapper.mapQueryToMqttFilter("r/$key/**", "", "r"))
        }
        assertEquals("r/%00", ZenohTopicMapper.mapToZenohKey("data/", "data", "r"))
        assertEquals("data/", ZenohTopicMapper.mapToMqttTopic("r/%00", "data", "r"))
    }

    @Test
    fun `native keys that only look encoded are kept as they are`() {
        listOf("50%", "%", "%%", "%2", "%zz", "%2a", "a%00b", "a%40b", "%F0%9F", "%F0%80%80%80", "%F4%BF%BF%BF", "%FF").forEach { key ->
            assertEquals(key, ZenohTopicMapper.mapToMqttTopic(key, "", ""))
        }
    }

    @Test
    fun `encoding is reversible and always gives a legal key without wildcards`() {
        val parts = listOf("%", "0", "2", "4", "5", "A", "F", "3", "9", "8", "*", "\$", "?", "@", "/", "x", "\uD83D\uDE00", "%00", "%F0%9F%98%80")
        val random = Random(1)
        val keys = mutableMapOf<String, String>()
        repeat(20_000) {
            val topic = (0..random.nextInt(8)).joinToString("") { parts.random(random) }
            val key = ZenohTopicMapper.mapToZenohKey(topic, "", "")!!
            assertEquals(topic, ZenohTopicMapper.mapToMqttTopic(key, "", ""))
            assertEquals(topic, keys.getOrPut(key) { topic })
            assertTrue(key, !key.contains('*') && key.split('/').none { it.startsWith('@') })
            KeyExpr.tryFrom(key).close()
        }
    }
}
