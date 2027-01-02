package at.rocworks

import at.rocworks.data.BrokerMessage
import at.rocworks.stores.MessageStoreType
import at.rocworks.stores.PayloadFormat
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.MessageStorePostgres
import at.rocworks.stores.postgres.PostgresDialect
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.Callable
import java.util.concurrent.Executors

/** Last values and retained messages in MonsterDB and in PostgreSQL */
class MessageStorePostgresTest(database: String) : MonsterDBStoreTest(database) {
    private fun store(format: PayloadFormat = PayloadFormat.DEFAULT, name: String = newTable()): MessageStorePostgres {
        val store = MessageStorePostgres(name, url, user, password, null, format, if (isMonsterDB) MonsterDB else PostgresDialect.PostgreSQL)
        deploy(store)
        waitUntil("connected") { store.getConnectionStatus() }
        assertTrue(runBlocking { store.createTable() && store.tableExists() })
        return store
    }

    private fun MessageStorePostgres.payload(topic: String) = get(topic)?.let { String(it.payload) }

    private fun MessageStorePostgres.find(filter: String): Map<String, String> {
        val found = mutableMapOf<String, String>()
        findMatchingMessages(filter) { found[it.topicName] = String(it.payload); true }
        return found
    }

    @Test
    fun keepsTheLastMessageOfATopic() {
        val store = store()
        assertEquals(if (isMonsterDB) MessageStoreType.MONSTERDB else MessageStoreType.POSTGRES, store.getType())
        store.addAll(listOf(message("a", "1"), message("a/b", "text"), message("a/b/c", ""), message("a_b/c", """{"v": 1.0}""")))
        val full = BrokerMessage(
            topicName = "a", payload = byteArrayOf(0, -1), qosLevel = 2, isRetain = true, clientId = "other", time = noon.plusSeconds(1), messageExpiryInterval = 60,
            contentType = "text/plain", responseTopic = "reply", correlationData = byteArrayOf(1, 2), userProperties = listOf("k" to "1", "k" to "2")
        )
        store.addAll(listOf(full))

        val read = store["a"]!!
        assertArrayEquals(full.payload, read.payload)
        assertArrayEquals(full.correlationData, read.correlationData)
        fun BrokerMessage.fields() = listOf(messageUuid, qosLevel, isRetain, clientId, time, messageExpiryInterval, contentType, responseTopic, userProperties)
        assertEquals(full.fields(), read.fields())
        assertNull(store["nothing"])
        assertEquals(mapOf("a/b" to "text", "a/b/c" to ""), store.find("a/#") - "a")
        assertEquals(mapOf("a_b/c" to """{"v": 1.0}"""), store.find("a_b/+"))
        val topics = mutableSetOf<String>()
        store.findMatchingTopics("+") { topics.add(it) }
        assertEquals(setOf("a", "a_b"), topics)
        assertEquals(listOf("a/b", "a/b/c", "a_b/c"), store.findTopicsByName("*b*", true, "").sorted())

        store.delAll(listOf("a", "nothing", "a/b"))
        assertEquals(setOf("a/b/c", "a_b/c"), store.find("#").keys)
        assertTrue(store.dropStorage())
        assertFalse(runBlocking { store.tableExists() })
    }

    @Test
    fun storesJson() {
        val store = store(PayloadFormat.JSON)
        val config = """{"Unit": "kg", "Description": "My Pump", "Factor": 1.0}"""
        store.addAll(listOf(message("plant/pump/${Const.CONFIG_TOPIC}", config), message("text", "text")))
        assertEquals("plant/pump", store.findTopicsByConfig("Description", "pump", true, "").single().first)
        assertEquals("text", store.payload("text"))
        if (isMonsterDB) { // PostgreSQL cannot read a payload again that is stored as JSON
            assertEquals(config, store.payload("plant/pump/${Const.CONFIG_TOPIC}"))
            assertEquals(setOf(config), store.find("plant/#").values.toSet())
            val large = """{"text":"${"x".repeat(1_500_000)}"}"""
            store.addAll(listOf(message("zero", """{"a":"\u0000"}"""), message("large", large), message("after", "[1]")))
            assertEquals(large, store.payload("large"))
            assertEquals("""{"a":"\u0000"}""", store.payload("zero"))
            assertEquals("[1]", store.payload("after"))
        }
    }

    @Test(timeout = 60_000)
    fun storesLargeBlocks() {
        val store = store()
        store.addAll((1..30).map { message("large/$it", ByteArray(1_000_000)) }) // 30 MB
        var count = 0
        store.findMatchingMessages("large/#") { if (it.payload.size == 1_000_000) count++; true }
        assertEquals(30, count)

        val longTopic = "level" + "/0123456789abcdef".repeat(1100) // 18 KB. PostgreSQL can store it only because it compresses it.
        store.addAll(listOf(message("before", "1"), message("too/large", ByteArray(17 shl 20)), message(longTopic, "1"), message("after", "1")))
        assertEquals(listOf("1", "1"), listOf("before", "after").map { store.payload(it) })
        for (topic in listOf("too/large", longTopic)) if (isMonsterDB) assertNull(store[topic]) else assertNotNull(store[topic])
    }

    @Test(timeout = 90_000)
    fun purgesByTime() {
        val store = store()
        (0 until 10).forEach { block -> store.addAll((0 until 1000).map { message("t/$block/$it", "1", noon.plusSeconds(it.toLong())) }) }
        assertEquals(4000, store.purgeOldMessages(noon.plusSeconds(400)).deletedCount)
        assertEquals(0, store.purgeOldMessages(noon.plusSeconds(400)).deletedCount)
        assertEquals(6000, store.find("t/#").size)
    }

    /** As the brokers of a cluster */
    @Test(timeout = 60_000)
    fun severalBrokersWriteTheSameTopics() {
        val first = store()
        val all = listOf(first) + (1..3).map { store(name = first.getName()) }
        val pool = Executors.newFixedThreadPool(all.size)
        try {
            pool.invokeAll(all.mapIndexed { broker, store -> Callable {
                repeat(50) { block -> store.addAll(listOf(message("same", "$broker/$block"), message("own/$broker/$block", "1"))) }
            } }).forEach { it.get() }
        } finally {
            pool.shutdown()
        }
        assertEquals(200, first.find("own/#").size) // No block is lost because of a conflict
        assertTrue(first.payload("same")!!.endsWith("/49"))
    }
}
