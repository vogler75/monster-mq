package at.rocworks

import at.rocworks.bus.ZenohTopicMapper
import at.rocworks.data.TopicTree
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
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
    fun `a first-level wildcard does not cover the filters for topics starting with $`() {
        listOf(
            listOf("#", "\$SYS/#"), listOf("+/x", "\$a/x", "b/#"), listOf("+/+/+", "\$SYS/broker/load", "plant/#"), listOf("+", "\$a")
        ).forEach { assertEquals(it, ZenohTopicMapper.minimalFilters(it)) }
        assertEquals(listOf("\$a/#"), ZenohTopicMapper.minimalFilters(listOf("\$a/#", "\$a/x", "\$a/+/y")))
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
    fun `query expressions map to store filters`() {
        fun map(key: String, localPrefix: String = "", remotePrefix: String = "monstermq/mqtt") =
            ZenohTopicMapper.storeFilters(key, localPrefix, remotePrefix)

        assertEquals(listOf("sensors/#"), map("monstermq/mqtt/sensors/**"))
        assertEquals(listOf("data/zenoh/sensors/+/temp"), map("monstermq/mqtt/sensors/*/temp", "data/zenoh"))
        assertEquals(listOf("/a*/+"), map("monstermq/mqtt/%00/a%2A/*"))
        // A literal + in a query must not turn into an MQTT wildcard
        assertEquals(emptyList<String>(), map("monstermq/mqtt/sensors/+/temp"))
        assertEquals(listOf("a/#"), map("x+y/a/**", remotePrefix = "x+y"))

        // # is only allowed at the end, and MQTT has no wildcard inside a level
        assertEquals(listOf("#"), map("monstermq/mqtt/**/temp"))
        assertEquals(listOf("plant/#"), map("monstermq/mqtt/plant/**/temp"))
        assertEquals(listOf("plant/+/temp"), map("monstermq/mqtt/plant/line$*/temp"))
    }

    @Test
    fun `queries broader than the remote prefix map to store filters`() {
        fun map(key: String, localPrefix: String = "", remotePrefix: String = "monstermq/mqtt") =
            ZenohTopicMapper.storeFilters(key, localPrefix, remotePrefix)

        listOf("**", "monstermq/**", "*/mqtt/**", "**/mqtt/**", "mon$*/**", "monstermq/mqtt/**").forEach {
            assertEquals(it, listOf("#"), map(it))
            assertEquals(it, listOf("data/#"), map(it, "data"))
        }
        assertEquals(listOf("a/+"), map("*/*/a/*"))
        // ** covers the first level of the prefix or also matches below it
        assertEquals(listOf("#"), map("**/b/x", remotePrefix = "a/b"))
        assertEquals(listOf("data"), map("monstermq/*", "data"))
        listOf("other/**", "*", "monstermq/*", "*/x/**", "root/**").forEach { assertEquals(it, emptyList<String>(), map(it)) }
        // Zenoh wildcards do not match levels starting with @
        assertEquals(emptyList<String>(), map("**", remotePrefix = "@site"))
        assertEquals(listOf("#"), map("@site/**", remotePrefix = "@site"))
    }

    @Test
    fun `store filters find every topic that a query matches`() {
        val random = Random(2)
        val levels = listOf("a", "b", "ab", "", "\$", "@a")
        val chunks = listOf("a", "b", "ab", "*", "**", "a$*", "$*b", "%00", "%24", "%40a")
        var matches = 0
        repeat(20_000) {
            val query = KeyExpr.autocanonize((0..random.nextInt(4)).joinToString("/") { chunks.random(random) }).toString()
            val topic = (0..random.nextInt(4)).joinToString("/") { levels.random(random) }
            val prefix = listOf("", "a", "a/b").random(random)
            val key = ZenohTopicMapper.mapToZenohKey(topic, "", prefix) ?: return@repeat
            if (KeyExpr.tryFrom(query).intersects(KeyExpr.tryFrom(key))) {
                matches++
                val filters = ZenohTopicMapper.storeFilters(query, "", prefix)
                // The MQTT rule for topics starting with $ does not apply to the stores
                assertTrue("$query $key $filters", filters.any { TopicTree.matches("x/$it", "x/$topic") })
            }
        }
        assertTrue(matches > 1_000)
    }

    @Test
    fun `reply keys are legal, match the query and differ between brokers`() {
        assertEquals("r/a/broker-1/temp", ZenohTopicMapper.replyKey("r/a/*/temp", "broker-1"))
        assertEquals("foonode.x/_/_/b_", ZenohTopicMapper.replyKey("foo$*/**/*/b$*", "node.x"))
        // Zenoh cannot send a key of more than 65,535 bytes
        assertTrue(ZenohTopicMapper.replyKey("r" + "/*".repeat(990), "broker".repeat(10)).length < 2_100)

        val random = Random(3)
        val chunks = listOf("a", "b", "*", "**", "a$*", "$*b", "$*a$*", "%00")
        val ids = listOf("a", "b", "aa", "a b", "a/b", "@a", "%40a", "*", "**", "$*", "#", "?", "\u00e4", "\uD83D\uDE00")
        repeat(3_000) {
            val query = KeyExpr.autocanonize((0..random.nextInt(4)).joinToString("/") { chunks.random(random) })
            if (query.toString().contains('*')) {
                val keys = ids.map { ZenohTopicMapper.replyKey(query.toString(), it) }
                assertEquals(query.toString(), ids.size, keys.toSet().size)
                keys.forEach { assertTrue("$query $it", !it.contains('*') && query.intersects(KeyExpr.tryFrom(it))) }
            }
        }
    }

    @Test
    fun `mqtt filters are intersected`() {
        listOf(
            Triple("#", "a/+", "a/+"), Triple("a/#", "a", "a"), Triple("a/#", "+/b/#", "a/b/#"), Triple("+/b", "a/+", "a/b"),
            Triple("+", "+", "+"), Triple("a/b", "a/b", "a/b"), Triple("a", "a/b", null), Triple("a/+", "b/#", null),
            Triple("a/+", "a", null), Triple("#", "#", "#"), Triple("#", "\$SYS/#", "\$SYS/#")
        ).forEach { (a, b, expected) ->
            assertEquals(expected, ZenohTopicMapper.intersect(a, b))
            assertEquals(expected, ZenohTopicMapper.intersect(b, a))
        }
    }

    @Test
    fun `sample keys with wildcards are not mapped to a topic`() {
        listOf("a/*", "a/**", "a/b$*", "p/+/q", "p/x+", "%00").forEach { key ->
            assertNull(key, ZenohTopicMapper.mapToMqttTopic("r/$key", "", "r"))
        }
        listOf("a/+", "a/#", "").forEach { assertNull(it, ZenohTopicMapper.mapToZenohKey(it, "", "r")) }
    }

    @Test
    fun `text that is not legal in MQTT or Zenoh gives no topic and no key`() {
        // Half of a character, for example from a JSON escape
        listOf("a/\uD83D", "\uDE00/a", "a\u0000").forEach {
            assertNull(ZenohTopicMapper.mapToZenohKey(it, "", "r"))
            assertNull(ZenohTopicMapper.mapToMqttTopic("r/$it", "", "r"))
        }
        // The key is shorter than the topic
        assertNull(ZenohTopicMapper.mapToMqttTopic("x".repeat(65_530), "data/zenoh", ""))
        assertEquals(65_535, ZenohTopicMapper.mapToMqttTopic("x".repeat(65_530), "data", "")?.length)
    }

    @Test
    fun `the length of a key is counted in bytes`() {
        mapOf("x".repeat(65_535) to true, "x".repeat(65_536) to false, "\u00e4".repeat(32_767) to true, "\u00e4".repeat(32_768) to false)
            .forEach { (key, expected) -> assertEquals(expected, ZenohTopicMapper.isShortEnough(key)) }
        assertFalse(ZenohTopicMapper.isShortEnough(ZenohTopicMapper.mapToZenohKey("$".repeat(22_000), "", "r")!!))
    }

    @Test
    fun `only queries that nobody needs are too complex`() {
        listOf("**", "r/**/a/**/b/**/c/**", "r/" + "a$*b$*c/".repeat(100) + "x", "r/**/a$*/b", "r/**/$*a$*/b", "r/" + "a".repeat(60_000))
            .forEach { assertFalse(it, ZenohTopicMapper.isTooComplex(it)) }
        listOf("**/a/**/b/**/c/**/d/**", "**/a$*b$*c", "r/" + "*/".repeat(1_000) + "x").forEach { assertTrue(it, ZenohTopicMapper.isTooComplex(it)) }
    }

    @Test
    fun `prefixes match complete levels only`() {
        assertNull(ZenohTopicMapper.mapToZenohKey("data/zenoh/secret", "data/zen", "r"))
        assertNull(ZenohTopicMapper.mapToMqttTopic("root/x", "data", "ro"))
        assertTrue(ZenohTopicMapper.storeFilters("root/**", "data", "ro").isEmpty())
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

        // An empty level below the prefix is a topic of its own
        mapOf("data/" to "data", "+/" to "data", "data/zenoh/" to "data/zenoh", "data/zenoh/" to "data/zenoh/").forEach { (filter, prefix) ->
            assertEquals("r/%00", ZenohTopicMapper.subscriptionKey(filter, prefix, "r"))
            assertEquals("%00", ZenohTopicMapper.subscriptionKey(filter, prefix, ""))
        }
        assertEquals("r/%00/*", ZenohTopicMapper.subscriptionKey("data//+", "data", "r"))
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
            assertEquals(listOf("$topic/#"), ZenohTopicMapper.storeFilters("r/$key/**", "", "r"))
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
