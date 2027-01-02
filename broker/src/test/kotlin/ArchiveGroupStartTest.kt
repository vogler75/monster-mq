package at.rocworks

import at.rocworks.bus.EventBusAddresses
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.ArchiveGroup
import at.rocworks.handlers.ArchiveHandler
import at.rocworks.handlers.MessageHandler
import at.rocworks.stores.MessageStoreMemory
import at.rocworks.stores.sqlite.SQLiteClient
import at.rocworks.stores.sqlite.SQLiteVerticle
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.mockito.Mockito
import java.sql.Connection
import java.sql.Driver
import java.sql.DriverManager
import java.sql.DriverPropertyInfo
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Statement
import java.util.Properties
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Logger

/** Archive groups that are started at runtime, as the GraphQL mutation does it */
class ArchiveGroupStartTest {
    @get:Rule
    val folder = TemporaryFolder()

    private val vertx = Vertx.vertx()
    private val singleton = Monster::class.java.getDeclaredField("singleton").apply { isAccessible = true }
    private val previousMonster = singleton.get(null)
    private val database = FakeDatabase()
    private val messageHandler = MessageHandler(MessageStoreMemory("Retained"), emptyList())
    private val archiveGroups = JsonArray()
    private val archiveHandler by lazy {
        ArchiveHandler(vertx, JsonObject()
            .put("ConfigStoreType", "NONE")
            .put("SQLite", JsonObject().put("Path", folder.root.path))
            .put("Postgres", JsonObject().put("Url", "jdbc:fake:").put("User", "").put("Pass", ""))
            .put("ArchiveGroups", archiveGroups), null, null)
    }

    /** Stands for PostgreSQL. Only what MessageArchivePostgres and MessageStorePostgres need to run. */
    private class FakeDatabase : Driver {
        @Volatile var isReachable = true
        @Volatile var connectDelayMs = 0L
        @Volatile var createTableDelayMs = 0L
        @Volatile var canCreateTables = true
        val tables: MutableSet<String> = ConcurrentHashMap.newKeySet()
        val archivedTopics = ConcurrentLinkedQueue<String>()
        val waiting = AtomicInteger()
        val connects = AtomicInteger()
        val disconnects = AtomicInteger()

        override fun acceptsURL(url: String) = url.startsWith("jdbc:fake:")
        override fun connect(url: String, info: Properties): Connection? {
            if (!acceptsURL(url)) return null
            delay { connectDelayMs }
            check()
            connects.incrementAndGet()
            return Mockito.mock(Connection::class.java) { call ->
                when (call.method.name) {
                    "createStatement" -> statement()
                    "prepareStatement" -> preparedStatement(call.getArgument(0))
                    "isValid" -> isReachable
                    "close" -> { disconnects.incrementAndGet(); null }
                    else -> Mockito.RETURNS_DEFAULTS.answer(call)
                }
            }
        }

        /** Like with a real connection, an interrupt does not end the delay */
        private fun delay(ms: () -> Long) {
            if (ms() == 0L) return
            waiting.incrementAndGet()
            val start = System.nanoTime()
            while (System.nanoTime() - start < ms() * 1_000_000) try { Thread.sleep(10) } catch (_: InterruptedException) {}
        }
        private fun check() { if (!isReachable) throw SQLException("Connection refused") }
        private fun tableOf(sql: String) = Regex("(?:EXISTS|INTO) (\\w+)").find(sql)!!.groupValues[1]
        private fun resultSet(hasRow: Boolean) = Mockito.mock(ResultSet::class.java).also { Mockito.`when`(it.next()).thenReturn(hasRow) }

        private fun statement() = Mockito.mock(Statement::class.java) { call ->
            when (call.method.name) {
                "executeUpdate" -> {
                    check()
                    val sql = call.getArgument<String>(0)
                    if (sql.startsWith("CREATE TABLE")) {
                        delay { createTableDelayMs }
                        if (!canCreateTables) throw SQLException("permission denied for schema public")
                        tables.add(tableOf(sql))
                    }
                    0
                }
                "executeQuery" -> resultSet(false)
                else -> Mockito.RETURNS_DEFAULTS.answer(call)
            }
        }

        private fun preparedStatement(sql: String): PreparedStatement {
            val batch = mutableListOf<String>()
            var first = ""
            return Mockito.mock(PreparedStatement::class.java) { call ->
                when (call.method.name) {
                    "setString" -> { if (call.getArgument<Int>(0) == 1) first = call.getArgument(1); null }
                    "addBatch" -> { batch.add(first); null }
                    "executeQuery" -> resultSet(first in tables)
                    "executeBatch" -> {
                        check()
                        if (tableOf(sql) !in tables) throw SQLException("relation \"${tableOf(sql)}\" does not exist")
                        if (tableOf(sql).endsWith("archive")) archivedTopics.addAll(batch)
                        IntArray(batch.size)
                    }
                    else -> Mockito.RETURNS_DEFAULTS.answer(call)
                }
            }
        }

        override fun getPropertyInfo(url: String, info: Properties) = emptyArray<DriverPropertyInfo>()
        override fun getMajorVersion() = 1
        override fun getMinorVersion() = 0
        override fun jdbcCompliant() = false
        override fun getParentLogger(): Logger = Logger.getGlobal()
    }

    private fun <T> Future<T>.get(): T = toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)

    @Before
    fun setUp() {
        singleton.set(null, Mockito.mock(Monster::class.java)) // Not clustered, so this node is the leader
        DriverManager.registerDriver(database)
        vertx.deployVerticle(SQLiteVerticle()).get()
        vertx.deployVerticle(messageHandler).get()
        archiveHandler.setMessageHandler(messageHandler)
    }

    @After
    fun tearDown() {
        archiveHandler.getDeployedArchiveGroups().keys.forEach { archiveHandler.stopArchiveGroup(it).get() }
        database.connectDelayMs = 0
        database.createTableDelayMs = 0
        vertx.close().get()
        DriverManager.deregisterDriver(database)
        singleton.set(null, previousMonster)
    }

    private fun configure(lastValType: String, archiveType: String, queueType: String = "NONE", name: String = "Test") {
        archiveGroups.add(JsonObject().put("Name", name).put("TopicFilter", JsonArray().add("test/#"))
            .put("LastValType", lastValType).put("ArchiveType", archiveType).put("QueueType", queueType))
    }

    private fun start(name: String = "Test") = assertTrue(archiveHandler.startArchiveGroup(name).get())

    private fun publish(count: Int, handler: MessageHandler = messageHandler) = repeat(count) {
        handler.saveMessage(BrokerMessage(topicName = "test/$it", payload = "$it".toByteArray(), qosLevel = 0, isRetain = false, clientId = "client"))
    }

    /** Messages per second that were written since the last call */
    private fun written(): Double =
        vertx.eventBus().request<JsonObject>(EventBusAddresses.Archive.groupMetrics("Test"), JsonObject()).get().body().getDouble("messagesOut")

    private fun waitFor(what: String, seconds: Int = 10, condition: () -> Boolean) {
        val end = System.nanoTime() + seconds * 1_000_000_000L
        while (!condition()) {
            assertTrue("Timeout: $what", System.nanoTime() < end)
            Thread.sleep(10)
        }
    }

    @Test
    fun `messages published directly after the start are archived`() {
        database.connectDelayMs = 300
        configure("MEMORY", "POSTGRES")
        start()
        publish(20)
        waitFor("20 rows") { database.archivedTopics.size == 20 }
        assertTrue(written() > 0)
    }

    @Test
    fun `an unreachable database does not hold up the start and no message counts as written`() {
        database.isReachable = false
        configure("POSTGRES", "POSTGRES", "MEMORY")
        start()
        publish(20)
        Thread.sleep(1000)
        assertEquals(0.0, written(), 0.0)
        val group = archiveHandler.getDeployedArchiveGroups().getValue("Test")
        assertThrows(IllegalStateException::class.java) { group.writeToArchive(emptyList()) }

        database.isReachable = true
        waitFor("20 rows after the database is back", 20) { database.archivedTopics.size == 20 }
        waitFor("the messages count as written") { written() > 0 }
    }

    @Test
    fun `groups do not need the worker threads of the broker while their database does not accept connections`() {
        database.connectDelayMs = 60_000
        startMoreGroupsThanWorkerThreads()
    }

    @Test
    fun `groups do not need the worker threads of the broker while their database does not answer`() {
        database.createTableDelayMs = 60_000
        startMoreGroupsThanWorkerThreads()
    }

    @Test
    fun `a group can be started again while threads of earlier starts are still blocked`() {
        database.connectDelayMs = 60_000
        configure("MEMORY", "POSTGRES")
        repeat(7) {
            start()
            waitFor("connection attempt ${it + 1}") { database.waiting.get() == it + 1 }
            assertTrue(archiveHandler.stopArchiveGroup("Test").get())
        }
    }

    private fun startMoreGroupsThanWorkerThreads() {
        val groups = VertxOptions.DEFAULT_WORKER_POOL_SIZE + 5
        repeat(groups) {
            configure("MEMORY", "POSTGRES", name = "Test$it")
            start("Test$it")
        }
        waitFor("all groups wait for the database") { database.waiting.get() == groups }
        vertx.executeBlocking(Callable { 1 }).toCompletionStage().toCompletableFuture().get(1, TimeUnit.SECONDS)
    }

    @Test
    fun `the table is created later if that fails at first`() {
        database.canCreateTables = false
        configure("MEMORY", "POSTGRES")
        start()
        publish(20)
        Thread.sleep(500)
        database.canCreateTables = true
        waitFor("20 rows") { database.archivedTopics.size == 20 }
    }

    @Test
    fun `messages are written without the right to create tables if the table exists`() {
        database.canCreateTables = false
        database.tables.add("testarchive")
        configure("MEMORY", "POSTGRES")
        start()
        publish(20)
        waitFor("20 rows") { database.archivedTopics.size == 20 }
    }

    @Test
    fun `a group can be stopped during its start and while its database is unreachable`() {
        database.isReachable = false
        configure("POSTGRES", "POSTGRES")
        val start = archiveHandler.startArchiveGroup("Test")
        assertTrue(archiveHandler.stopArchiveGroup("Test").get())
        assertTrue(start.isComplete)
        assertFalse(archiveHandler.getArchiveGroupStatus("Test").getBoolean("deployed"))

        database.isReachable = true
        Thread.sleep(4000) // The connection is tried again every 3 seconds
        assertFalse(archiveHandler.getArchiveGroupStatus("Test").getBoolean("deployed"))
        assertEquals(emptySet<String>(), database.tables)
    }

    @Test
    fun `a stopped group leaves no threads behind while its database is unreachable`() {
        database.isReachable = false
        configure("MEMORY", "POSTGRES")
        configure("POSTGRES", "POSTGRES", name = "Test2")
        repeat(3) {
            listOf("Test", "Test2").map { archiveHandler.startArchiveGroup(it) }
            Thread.sleep(200)
            listOf("Test", "Test2").forEach { assertTrue(archiveHandler.stopArchiveGroup(it).get()) }
        }
        waitFor("the end of the threads") { Thread.getAllStackTraces().keys.none { it.name.startsWith("archive-group-Test") } }
    }

    @Test
    fun `two starts at the same time deploy the group once`() {
        configure("MEMORY", "POSTGRES")
        val starts = List(2) { archiveHandler.startArchiveGroup("Test") }
        starts.forEach { assertTrue(it.get()) }
        waitFor("the table") { "testarchive" in database.tables }
        assertEquals(1, database.connects.get())
    }

    @Test
    fun `a connection that is established after the stop is closed`() {
        database.connectDelayMs = 500
        configure("MEMORY", "POSTGRES")
        start()
        assertTrue(archiveHandler.stopArchiveGroup("Test").get())
        waitFor("the connection") { database.connects.get() == 1 }
        waitFor("its end") { database.disconnects.get() == 1 }
    }

    @Test
    fun `a group does not start without its queue`() {
        configure("MEMORY", "POSTGRES", "DISK")
        archiveGroups.getJsonObject(0).put("QueueDiskPath", folder.newFile().path) // Not a directory
        assertFalse(archiveHandler.startArchiveGroup("Test").get())
        assertFalse(archiveHandler.getArchiveGroupStatus("Test").getBoolean("deployed"))
    }

    @Test
    fun `the broker starts a group without its queue if that cannot be opened`() {
        configure("NONE", "POSTGRES", "DISK")
        val config = archiveGroups.getJsonObject(0).put("QueueDiskPath", folder.newFile().path) // Not a directory
        val group = ArchiveGroup.fromConfig(config, JsonObject().put("Postgres", JsonObject().put("Url", "jdbc:fake:").put("User", "").put("Pass", "")))
        vertx.deployVerticle(group, group.deploymentOptions()).get()
        val handler = MessageHandler(MessageStoreMemory("Retained"), listOf(group))
        vertx.deployVerticle(handler).get()
        publish(20, handler)
        waitFor("20 rows") { database.archivedTopics.size == 20 }
    }

    @Test
    fun `a batch that SQLite refuses does not count as written`() {
        configure("MEMORY", "SQLITE", "MEMORY")
        start()
        publish(1)
        waitFor("the first message") { written() > 0 }

        val sqlite = SQLiteClient(vertx, "${folder.root.path}/monstermq-Test-archive.db")
        sqlite.executeUpdate("ALTER TABLE testarchive RENAME TO moved").get()
        publish(20)
        Thread.sleep(1000)
        assertEquals(0.0, written(), 0.0)

        sqlite.executeUpdate("ALTER TABLE moved RENAME TO testarchive").get()
        waitFor("21 rows") { sqlite.executeQuery("SELECT COUNT(*) AS n FROM testarchive").get().getJsonObject(0).getInteger("n") == 21 }
        waitFor("the messages count as written") { written() > 0 }
    }

    @Test
    fun `a group without an archive counts its messages as at the start of the broker`() {
        configure("MEMORY", "NONE")
        start()
        publish(20)
        waitFor("the messages count") { written() > 0 }
    }
}
