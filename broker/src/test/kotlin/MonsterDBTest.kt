package at.rocworks

import at.rocworks.data.BrokerMessage
import at.rocworks.data.TopicTree
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.PostgresDialect
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import org.mockito.Mockito
import org.postgresql.core.BaseConnection
import org.postgresql.core.TransactionState
import java.sql.BatchUpdateException
import java.sql.Connection
import java.sql.DatabaseMetaData
import java.sql.SQLException
import java.time.Instant
import java.util.logging.Logger

/** What the stores do differently for MonsterDB. The tests with a database are in [MessageArchiveMonsterDBTest]. */
class MonsterDBTest {
    private var rollbacks = 0
    private val stored = mutableListOf<String>()
    private var calls = 0
    private var state = TransactionState.IDLE
    private var isClosed = false

    /** [refuse] is asked before each command whether the database refuses it, because it is busy */
    private fun connection(autoCommit: Boolean, refuse: (String) -> Boolean = { false }): Connection = Mockito.mock(BaseConnection::class.java) { call ->
        fun command(name: String, newState: TransactionState) {
            if (refuse(name)) throw SQLException("query capacity exhausted", "53300")
            state = newState
        }
        when (call.method.name) {
            "getAutoCommit" -> autoCommit
            "unwrap" -> call.mock
            "getTransactionState" -> state
            "execSQLUpdate" -> { command(call.getArgument(0), TransactionState.OPEN); null }
            "rollback" -> { command("ROLLBACK", TransactionState.IDLE); rollbacks++; null }
            "isClosed" -> isClosed
            "close" -> { isClosed = true; null }
            else -> throw AssertionError(call.method.name)
        }
    }

    private fun message(topic: String, size: Int = 1) =
        BrokerMessage(topicName = topic, payload = ByteArray(size), qosLevel = 0, isRetain = false, clientId = "client")

    /** Writes to a database that fails with the returned SQLSTATE */
    private fun write(messages: List<BrokerMessage>, series: Boolean = false, asJson: Boolean = false, error: (List<BrokerMessage>, Boolean) -> String?) {
        val insert = { part: List<BrokerMessage>, json: Boolean ->
            calls++
            error(part, json)?.let { throw BatchUpdateException("INSERT INTO ...", it, 0, null).apply { nextException = SQLException("reason", it) } }
            stored += part.map { if (json) "${it.topicName} as JSON" else it.topicName }
        }
        val logger = Logger.getLogger("MonsterDBTest")
        if (series) MonsterDB.writeSeries(connection(true), messages, asJson, logger, insert)
        else MonsterDB.writeMessages(connection(false), messages, asJson, logger, insert)
    }

    @Test
    fun `a conflict is repeated`() {
        write(listOf(message("a"), message("b"))) { _, _ -> if (calls < 4) "40001" else null }
        assertEquals(listOf("a", "b"), stored)
        assertEquals(3, rollbacks)

        rollbacks = 0
        var attempts = 0
        MonsterDB.transaction(connection(false)) { if (++attempts < 3) throw SQLException("conflict", "40001") }
        assertEquals(3, attempts)
        assertEquals(2, rollbacks)
    }

    @Test
    fun `only a time series is written again if the result of the commit is unknown`() {
        assertEquals("57P03", assertThrows(SQLException::class.java) { write(listOf(message("a"))) { _, _ -> "57P03" } }.sqlState)
        assertEquals(1, calls)
        write(listOf(message("b")), series = true) { _, _ -> if (calls < 3) "57P03" else null }
        assertEquals(listOf("b"), stored)
    }

    @Test
    fun `a write is repeated while the database is busy`() {
        write(listOf(message("a"))) { _, _ -> if (calls < 4) "53300" else null }
        write(listOf(message("b")), series = true) { _, _ -> if (calls < 7) "53300" else null }
        assertEquals(listOf("a", "b"), stored)
        assertEquals(3, rollbacks)
    }

    @Test
    fun `nothing is written before the transaction has begun`() {
        var begins = 0
        MonsterDB.transaction(connection(false) { it == "BEGIN" && ++begins < 3 }) {
            calls++
            assertEquals(TransactionState.OPEN, state)
        }
        assertEquals(3 to 1, begins to calls)
    }

    @Test
    fun `no transaction stays open if its rollback is refused`() {
        var refused = 0
        val connection = connection(false) { it == "ROLLBACK" && refused++ < 2 }
        MonsterDB.transaction(connection) { if (++calls < 2) throw SQLException("busy", "53300") }
        assertEquals(listOf(3, 1, 2), listOf(refused, rollbacks, calls))
        assertFalse(isClosed)

        assertThrows(SQLException::class.java) { MonsterDB.transaction(connection(false) { it == "ROLLBACK" }) { throw SQLException("lost", "08006") } }
        assertTrue("Without a rollback, only the end of the connection ends the transaction", isClosed)
    }

    @Test
    fun `a busy database is no reason to open another connection`() {
        fun isUsable(error: String) = MonsterDB.isUsable(Mockito.mock(BaseConnection::class.java) { call ->
            when (call.method.name) {
                "isValid" -> true
                "getMetaData" -> Mockito.mock(DatabaseMetaData::class.java) { MonsterDB.connectionUrl("jdbc:postgresql://host/db") }
                "unwrap" -> call.mock
                "execSQLQuery" -> throw SQLException("error", error)
                else -> throw AssertionError(call.method.name)
            }
        })
        assertTrue(isUsable("53300"))
        assertFalse(isUsable("08006"))
    }

    @Test
    fun `a condition has only times that MonsterDB accepts`() {
        val now = Instant.parse("2026-01-02T03:04:05.000006Z")
        assertEquals(now, MonsterDB.queryTime(now).toInstant())
        assertEquals("1677-09-21T00:12:43.145225Z", MonsterDB.queryTime(Instant.MIN).toInstant().toString())
        assertEquals("2262-04-11T23:47:16.854775Z", MonsterDB.queryTime(Instant.parse("9999-12-31T23:59:59Z")).toInstant().toString())
    }

    @Test
    fun `a commit that is stored on one node is no error, but not confirmed`() {
        fun commit(dialect: PostgresDialect, error: SQLException) =
            dialect.commit(Mockito.mock(Connection::class.java) { call -> if (call.method.name == "commit") throw error }, Logger.getLogger("MonsterDBTest"))
        val stored = SQLException("locally committed at index 7, second copy unconfirmed", "57P03")
        assertFalse(commit(MonsterDB, stored))
        assertTrue(MonsterDB.commit(Mockito.mock(Connection::class.java), Logger.getLogger("MonsterDBTest")))
        assertThrows(SQLException::class.java) { commit(PostgresDialect.PostgreSQL, stored) }
        for ((text, state) in listOf("the outcome is unknown" to "57P03", "locally committed" to "40001"))
            assertThrows(SQLException::class.java) { commit(MonsterDB, SQLException(text, state)) }
    }

    @Test
    fun `it gives up after some seconds`() {
        assertThrows(SQLException::class.java) { write(listOf(message("a"))) { _, _ -> "40001" } }
        assertEquals(10, calls)
    }

    @Test
    fun `other errors are not repeated and no message is lost`() {
        for (state in listOf("42P01", "08006", "25006")) {
            calls = 0
            assertThrows(SQLException::class.java) { write(listOf(message("a"), message("b"))) { _, _ -> state } }
            assertEquals(1, calls)
        }
        assertTrue(stored.isEmpty())
    }

    @Test
    fun `blocks are split before they exceed the limits of a commit`() {
        val sizes = mutableListOf<Pair<Int, Int>>()
        val messages = (1..30).map { message("large/$it", 1_000_000) } + (1..45_000).map { message("small/$it") }
        write(messages) { part, _ -> sizes += part.size to part.sumOf { it.payload.size }; null }
        assertEquals(messages.map { it.topicName }, stored)
        assertTrue("$sizes", sizes.size in 5..8 && sizes.all { it.first <= 20_000 && it.second <= 8 shl 20 })
        write(emptyList()) { _, _ -> throw AssertionError() }
    }

    @Test
    fun `only the message that cannot be stored is dropped`() {
        val messages = (1..1000).map { message("t/$it") }
        for (state in listOf("54000", "22P05", "22001")) {
            stored.clear()
            write(messages) { part, _ -> if (part.any { it.topicName in listOf("t/7", "t/800") }) state else null }
            assertEquals(messages.map { it.topicName } - "t/7" - "t/800", stored)
        }
    }

    @Test
    fun `a payload that cannot be stored as JSON is stored as binary data`() {
        write(listOf(message("a"), message("b"), message("c")), asJson = true) { part, json -> if (json && part.any { it.topicName == "b" }) "54000" else null }
        assertEquals(listOf("a as JSON", "b", "c as JSON"), stored)

        fun json(payload: String) = MonsterDB.payloadAsJson(BrokerMessage(topicName = "t", payload = payload.toByteArray(), qosLevel = 0, isRetain = false, clientId = "c"))
        assertEquals("""{"a":1}""", json("""{"a":1}"""))
        assertNull(json("""{"a":"\u0000"}"""))
        assertNull(json("text"))
        assertNull(json("\"${"x".repeat(1 shl 20)}\""))
    }

    @Test
    fun `the text of an error does not contain the SQL`() {
        val error = BatchUpdateException("Batch entry 0 INSERT INTO ...", "40001", 0, null).apply { nextException = SQLException("ERROR: conflict", "40001") }
        assertEquals("[40001] ERROR: conflict", MonsterDB.errorText(error))
        assertEquals("[08006] lost", MonsterDB.errorText(SQLException("lost", "08006")))
    }

    @Test
    fun `the URL gets the settings that the stores need`() {
        val counts = "options=-c%20monsterdb.conflict_counts=lower"
        val url = "jdbc:postgresql://host:5432/db"
        assertEquals("$url?$counts&logServerErrorDetail=false&targetServerType=primary", MonsterDB.connectionUrl(url))
        assertEquals("$url?ssl=true&$counts&logServerErrorDetail=false&targetServerType=primary", MonsterDB.connectionUrl("$url?ssl=true"))
        assertEquals("$url?options=-c%20a=b%20-c%20monsterdb.conflict_counts=lower&ssl=true&logServerErrorDetail=false&targetServerType=primary", MonsterDB.connectionUrl("$url?options=-c%20a=b&ssl=true"))
        val own = "$url?options=-c%20monsterdb.conflict_counts=exact&logServerErrorDetail=true&targetServerType=any"
        assertEquals(own, MonsterDB.connectionUrl(own))
        assertEquals("$url?targetServerType=any", MonsterDB.readOnlyUrl(url))
        assertEquals("$url?ssl=true&targetServerType=any", MonsterDB.readOnlyUrl("$url?ssl=true"))
        assertEquals(own, MonsterDB.readOnlyUrl(own))
    }

    @Test
    fun `a configuration needs a URL and no schema`() {
        val section = JsonObject().put("Url", "jdbc:postgresql://host:5432/db").put("User", "u").put("Pass", "p")
        assertNull(MonsterDB.configError(section))
        assertNull(MonsterDB.configError(section.copy().put("Schema", "")))
        assertTrue("(Url)" in MonsterDB.configError(null)!!)
        assertTrue("(Url)" in MonsterDB.configError(JsonObject().put("Url", " "))!!)
        assertTrue("has no schemas" in MonsterDB.configError(section.copy().put("Schema", "public"))!!)
    }

    @Test
    fun `the start finds every store that needs the section MonsterDB`() {
        fun stores(vararg settings: Pair<String, Any>) = Monster.storesInMonsterDB(JsonObject().apply { settings.forEach { put(it.first, it.second) } })
        fun type(value: String) = JsonObject().put("StoreType", value)
        assertEquals(emptyList<String>(), stores())
        assertEquals(emptyList<String>(), stores("DefaultStoreType" to "POSTGRES", "MonsterDB" to JsonObject()))
        // Sections without entries
        assertEquals(emptyList<String>(), Monster.storesInMonsterDB(JsonObject().putNull("Metrics").putNull("MetricsStore").putNull("UserManagement")))
        val all = listOf("SessionStoreType", "QueueStoreType", "RetainedStoreType", "ConfigStoreType", "UserManagement.StoreType", "Metrics.StoreType")
        assertEquals(all, stores("DefaultStoreType" to "MONSTERDB"))
        assertEquals(listOf("RetainedStoreType"), stores("RetainedStoreType" to "MONSTERDB"))
        assertEquals(listOf("SessionStoreType", "QueueStoreType"), stores("SessionStoreType" to "MONSTERDB"))
        assertEquals(listOf("UserManagement.StoreType"), stores("UserManagement" to type("MONSTERDB")))
        assertEquals(listOf("Metrics.StoreType"), stores("Metrics" to type("MONSTERDB")))
        assertEquals(emptyList<String>(), stores("Metrics" to type("MONSTERDB").put("Enabled", false)))
    }

    @Test
    fun `a topic filter becomes an index search and an exact check`() {
        val topics = listOf("a", "a/b", "a/b/c", "a_b/c", "axb/c", "a%b", "a\\b", "a.b", "a(b", "a/\nb", "/", "", "b/a")
        for (filter in listOf("#", "a/#", "a_b/#", "+", "+/+", "a/+/c", "a\\b/#", "a.b/#", "a(b/#", "+/b/#", "/#", "b/#")) {
            val (condition, parameters) = MonsterDB.topicCondition(filter)
            val regex = parameters.lastOrNull()?.toRegex()
            assertEquals(filter, topics.filter { TopicTree.matches(filter, it) }, topics.filter { regex == null || regex.matches(it) })
            if (filter != "#") {
                assertEquals("topic LIKE ? AND topic ~ ?", condition)
                assertFalse('\\' in parameters[0]) // An escape character would prevent the index search
                val like = parameters[0].map { if (it == '%') "(?s).*" else if (it == '_') "(?s)." else Regex.escape("$it") }.joinToString("").toRegex()
                assertTrue(filter, topics.filter { regex!!.matches(it) }.all { like.matches(it) })
            }
        }
        assertEquals("topic = ?" to listOf("a_b%"), MonsterDB.topicCondition("a_b%"))
    }
}
