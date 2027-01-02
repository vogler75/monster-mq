package at.rocworks

import at.rocworks.data.BrokerMessage
import at.rocworks.stores.DatabaseConnection
import at.rocworks.stores.IQueueStoreSync
import at.rocworks.stores.QueueStoreAsync
import at.rocworks.stores.mongodb.QueueStoreMongoDB
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.PostgresDialect
import at.rocworks.stores.postgres.QueueStorePostgres
import at.rocworks.stores.sqlite.QueueStoreSQLite
import at.rocworks.stores.sqlite.SQLiteVerticle
import com.mongodb.MongoException
import com.mongodb.client.MongoCollection
import io.vertx.core.Future
import io.vertx.core.Vertx
import org.bson.Document
import org.bson.types.Binary
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import org.mockito.Mockito
import org.postgresql.core.BaseConnection
import org.postgresql.core.TransactionState
import java.io.File
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.SQLException
import java.sql.Savepoint
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

/** A queue store reports a write when it is committed, and it reports an error. */
class QueueStoreWriteTest {
    private val vertx = Vertx.vertx()

    @After
    fun tearDown() { vertx.close().join() }

    private fun <T> Future<T>.join(): T = toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)

    private fun messages(count: Int) = (1..count).map {
        Pair(BrokerMessage(topicName = "a", payload = "$it".toByteArray(), qosLevel = 1, isRetain = false, clientId = "publisher"), listOf("client"))
    }

    @Test
    fun `SQLite`() {
        val file = File.createTempFile("monstermq-queue-", ".db").apply { deleteOnExit() }
        vertx.deployVerticle(SQLiteVerticle()).join()
        val store = QueueStoreSQLite(file.absolutePath).also { vertx.deployVerticle(it).join() }
        val queue = QueueStoreAsync(store).also { vertx.deployVerticle(it).join() }
        DriverManager.getConnection("jdbc:sqlite:${file.absolutePath}").use { connection ->
            fun execute(sql: String) = connection.createStatement().use { it.execute(sql) }
            for (round in 1..20) {
                queue.enqueueMessages(messages(500)).join()
                val count = connection.createStatement().use { it.executeQuery("SELECT COUNT(*) FROM messagequeue").getInt(1) }
                assertEquals(round * 500, count)
            }
            execute("ALTER TABLE messagequeue RENAME TO other")
            assertThrows(ExecutionException::class.java) { queue.enqueueMessages(messages(1)).join() }
            execute("ALTER TABLE other RENAME TO messagequeue")
            queue.enqueueMessages(messages(1)).join()
        }
    }

    @Test
    fun `SQLite stores a batch once when the database is locked for a long time`() {
        val file = File.createTempFile("monstermq-queue-", ".db").apply { deleteOnExit() }
        vertx.deployVerticle(SQLiteVerticle()).join()
        val store = QueueStoreSQLite(file.absolutePath).also { vertx.deployVerticle(it).join() }
        val queue = QueueStoreAsync(store).also { vertx.deployVerticle(it).join() }
        DriverManager.getConnection("jdbc:sqlite:${file.absolutePath}").use { connection ->
            fun execute(sql: String) = connection.createStatement().use { it.execute(sql) }
            execute("BEGIN IMMEDIATE")
            val write = queue.enqueueMessages(messages(5))
            Thread.sleep(32_000) // Longer than a request of the event bus waits by default
            assertTrue(!write.isComplete)
            execute("COMMIT")
            write.join()
            assertEquals(5, connection.createStatement().use { it.executeQuery("SELECT COUNT(*) FROM messagequeue").getInt(1) })
        }
    }

    private fun setField(store: IQueueStoreSync, name: String, value: Any) =
        store.javaClass.getDeclaredField(name).apply { isAccessible = true }.set(store, value)

    @Test
    fun `MongoDB`() {
        val store = QueueStoreMongoDB("mongodb://localhost", "test")
        setField(store, "countersCollection", Mockito.mock(MongoCollection::class.java))
        setField(store, "collection", Mockito.mock(MongoCollection::class.java) { throw MongoException("No database") })
        assertThrows(MongoException::class.java) { store.enqueueMessages(messages(1)) }
    }

    @Test
    fun `MongoDB leaves out a message that is too large`() {
        val store = QueueStoreMongoDB("mongodb://localhost", "test")
        val stored = ArrayList<Int>()
        setField(store, "countersCollection", Mockito.mock(MongoCollection::class.java))
        setField(store, "collection", Mockito.mock(MongoCollection::class.java) { call ->
            @Suppress("UNCHECKED_CAST")
            if (call.method.name == "insertMany") (call.arguments[0] as List<Document>).mapTo(stored) { (it["payload"] as Binary).length() }
            null
        })
        fun message(size: Int) = Pair(BrokerMessage(topicName = "a", payload = ByteArray(size), qosLevel = 1, isRetain = false, clientId = "publisher"), listOf("client"))
        store.enqueueMessages(listOf(message(1), message(16 shl 20), message(15 shl 20), message(2)))
        assertEquals(listOf(1, 15 shl 20, 2), stored)
    }

    /** Accepts only rows without invalid data, like PostgreSQL an error ends the transaction. [maxRows] is the limit of one commit. */
    private class Database(
        private val dialect: PostgresDialect = PostgresDialect.PostgreSQL,
        private val maxRows: Int = Int.MAX_VALUE,
        private val error: (clientId: String, payload: String) -> String?
    ) {
        val committed = ArrayList<String>()
        private val rows = ArrayList<String>()
        private var isAborted = false
        var statements = 0
        val unconfirmed = ArrayDeque<Boolean>() // For the next commits, whether only one node has stored them
        private fun connection(): Connection = Mockito.mock(BaseConnection::class.java) { call ->
            when (call.method.name) {
                "prepareStatement" -> statement()
                "unwrap" -> call.mock
                "getTransactionState" -> TransactionState.IDLE
                "commit" -> {
                    assertTrue(!isAborted)
                    committed.addAll(rows)
                    rows.clear()
                    if (unconfirmed.removeFirstOrNull() == true) throw SQLException("locally committed at index 7", "57P03")
                    null
                }
                "setSavepoint" -> { assertTrue(!isAborted && dialect.hasSavepoints); val size = rows.size; Mockito.mock(Savepoint::class.java) { size } }
                "rollback" -> {
                    isAborted = false
                    val size = (call.arguments.firstOrNull() as Savepoint?)?.savepointId ?: 0
                    while (rows.size > size) rows.removeLast()
                    null
                }
                else -> Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }

        private fun statement(): PreparedStatement {
            var (clientId, payload) = "" to ""
            val batch = ArrayList<Pair<String, String>>()
            return Mockito.mock(PreparedStatement::class.java) { call ->
                when (call.method.name) {
                    "setString" -> { if (call.arguments[0] == 2) clientId = call.arguments[1] as String; null }
                    "setBytes" -> { if (call.arguments[0] == 4) payload = String(call.arguments[1] as ByteArray); null }
                    "addBatch" -> { batch.add(Pair(clientId, payload)); null }
                    "executeBatch" -> {
                        statements++
                        assertTrue(!isAborted)
                        val code = if (batch.size > maxRows) "54000" else batch.firstNotNullOfOrNull { error(it.first, it.second) }
                        code?.let { isAborted = true; throw SQLException("Error", it) }
                        batch.mapTo(rows) { it.second }
                        intArrayOf()
                    }
                    else -> Mockito.RETURNS_DEFAULTS.answer(call)
                }
            }
        }

        fun store() = QueueStorePostgres("jdbc:postgresql://localhost/none", "", "", dialect = dialect).also { connect(it) }

        fun connect(store: QueueStorePostgres) {
            val db = QueueStorePostgres::class.java.getDeclaredField("db").apply { isAccessible = true }.get(store) as DatabaseConnection
            db.connection = connection()
        }
    }

    @Test
    fun `PostgreSQL leaves out only what it does not accept`() {
        val longId = "x".repeat(8000)
        val database = Database { clientId, payload -> if (clientId == longId) "54000" else if (payload == "77") "22021" else null }
        val messages = messages(1000).map { (message, _) -> Pair(message, listOf("client", longId)) }
        database.store().enqueueMessages(messages)
        assertEquals((1..1000).filter { it != 77 }.map { "$it" }, database.committed)
        // The messages for the long client id are not tried one by one
        assertTrue("${database.statements} statements", database.statements < 60)
    }

    @Test
    fun `PostgreSQL repeats everything after another error`() {
        for (state in listOf("08006", "57P01", "53100", "40001", null)) {
            val database = Database { _, payload -> if (payload == "77") state ?: "" else null }
            assertThrows(RuntimeException::class.java) { database.store().enqueueMessages(messages(100)) }
            assertEquals(emptyList<String>(), database.committed)
        }
    }

    @Test
    fun `PostgreSQL repeats everything when it accepts no writes for a while`() {
        // Also with a long client id, whose messages alone could be invalid
        for (clientIds in listOf(listOf("client"), listOf("client", "x".repeat(8000)))) {
            val database = Database { _, _ -> "54000" }
            val messages = messages(100).map { (message, _) -> Pair(message, clientIds) }
            assertThrows(RuntimeException::class.java) { database.store().enqueueMessages(messages) }
            assertEquals(emptyList<String>(), database.committed)
        }
    }

    private val all = (1..1000).map { "$it" }

    @Test
    fun `MonsterDB stores a large batch in parts and leaves out only what it does not accept`() {
        val large = "x".repeat(9 shl 20)
        val database = Database(MonsterDB, maxRows = 100) { _, payload -> if (payload == large) "54000" else if (payload == "77") "22P02" else null }
        val tooLarge = BrokerMessage(topicName = "a", payload = large.toByteArray(), qosLevel = 1, isRetain = false, clientId = "publisher")
        val messages = messages(1000)
        database.store().enqueueMessages(messages.take(500) + Pair(tooLarge, listOf("client")) + messages.drop(500))
        assertEquals(all - "77", database.committed)
    }

    @Test
    fun `MonsterDB repeats a batch without the parts that are stored`() {
        // 54000 without a large message, and class 23: no reason to lose a message
        for (state in listOf("08006", "25006", "53200", "57P03", "57014", "23505", "54000", null)) {
            var isAvailable = false
            val database = Database(MonsterDB, maxRows = 100) { _, payload -> if (payload == "777" && !isAvailable) state ?: "" else null }
            val store = database.store()
            val messages = messages(1000)
            repeat(2) { assertThrows(RuntimeException::class.java) { store.enqueueMessages(messages) } }
            assertTrue("$state: ${database.committed.size} rows", database.committed.size in 1..999)
            isAvailable = true
            store.enqueueMessages(messages)
            assertEquals("$state", all, database.committed.sortedBy { it.toInt() })
            // The next batch is complete
            store.enqueueMessages(messages)
            assertEquals(2000, database.committed.size)
        }
    }

    @Test
    fun `MonsterDB repeats the whole batch with a new connection`() {
        var isAvailable = false
        val database = Database(MonsterDB, maxRows = 100) { _, payload -> if (payload == "777" && !isAvailable) "08006" else null }
        val store = database.store()
        val messages = messages(1000)
        assertThrows(RuntimeException::class.java) { store.enqueueMessages(messages) }
        database.committed.clear() // This node does not have them
        database.connect(store)
        isAvailable = true
        store.enqueueMessages(messages)
        assertEquals(all, database.committed)
    }

    @Test
    fun `MonsterDB reports a write when both nodes have it`() {
        val database = Database(MonsterDB) { _, _ -> null }
        val store = database.store()
        val messages = messages(1000)
        database.unconfirmed.addAll(listOf(true, true, true)) // The write, its confirmation and the next one
        repeat(2) { assertThrows(RuntimeException::class.java) { store.enqueueMessages(messages) } }
        store.enqueueMessages(messages)
        assertEquals(all, database.committed)
    }

    @Test
    fun `PostgreSQL without a connection`() {
        val store = QueueStorePostgres("jdbc:postgresql://localhost/none", "", "")
        assertThrows(RuntimeException::class.java) { store.enqueueMessages(messages(1)) }
    }
}
