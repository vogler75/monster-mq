package at.rocworks

import at.rocworks.handlers.ArchiveGroup
import at.rocworks.stores.ArchiveConfigStoreFactory
import at.rocworks.stores.DeviceConfigStoreFactory
import at.rocworks.stores.MessageArchiveType
import at.rocworks.stores.MessageStoreType
import at.rocworks.stores.MetricsStoreFactory
import at.rocworks.stores.MetricsStoreType
import at.rocworks.stores.PayloadFormat
import at.rocworks.stores.StoreType
import at.rocworks.stores.UserFactory
import at.rocworks.stores.factories.DataCatalogStoreFactory
import at.rocworks.stores.sqlite.ArchiveConfigStoreSQLite
import at.rocworks.stores.sqlite.SQLiteClient
import at.rocworks.stores.sqlite.SQLiteVerticle
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.util.concurrent.TimeUnit

class SQLiteStoreConfigTest {
    @get:Rule
    val folder = TemporaryFolder()

    private val vertx = Vertx.vertx()
    private val group = JsonObject().put("Name", "Test").put("LastValType", "SQLITE").put("ArchiveType", "SQLITE")

    private fun <T> Future<T>.get(): T = toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)

    @After
    fun tearDown() {
        vertx.close().get()
    }

    @Test
    fun `every store can use SQLite without the section SQLite`() {
        val config = JsonObject()
        assertNotNull(ArchiveConfigStoreFactory.createConfigStore(config, "SQLITE"))
        assertNotNull(DeviceConfigStoreFactory.create("SQLITE", config, vertx))
        assertNotNull(DataCatalogStoreFactory.create("SQLITE", config, vertx))
        MetricsStoreFactory.create(MetricsStoreType.SQLITE, config)
        UserFactory.create(StoreType.SQLITE, config, vertx)
        ArchiveGroup.fromConfig(group, config)
    }

    @Test
    fun `the broker starts when only the configuration and archive groups use SQLite`() {
        // Groups of an earlier start. The dashboard sets the connection "Default".
        val directory = folder.newFolder("sqlite")
        val store = ArchiveConfigStoreSQLite("$directory/monstermq.db")
        val mongoDb = JsonObject().put("Url", "mongodb://127.0.0.1:1") // Its session store starts without a server
        vertx.deployVerticle(SQLiteVerticle()).get()
        vertx.deployVerticle(store).get()
        listOf("SQLITE", "MONGODB").forEach {
            val group = JsonObject().put("Name", it).put("LastValType", "SQLITE").put("ArchiveType", it).put("DatabaseConnectionName", "Default")
            val sections = JsonObject().put("SQLite", JsonObject().put("Path", "$directory")).put("MongoDB", mongoDb)
            store.saveArchiveGroup(ArchiveGroup.fromConfig(group, sections), enabled = true).get()
        }

        val config = JsonObject().put("TCP", 0).put("MongoDB", mongoDb).put("SessionStoreType", "MONGODB")
            .put("ConfigStoreType", "SQLITE").put("QueueStoreType", "MEMORY").put("RetainedStoreType", "MEMORY")
        listOf("GraphQL", "MCP", "Metrics", "Dashboard", "Redfish").forEach { config.put(it, JsonObject().put("Enabled", false)) }
        val file = folder.newFile("config.yaml").apply { writeText(config.encodePrettily()) } // JSON is valid YAML
        val log = folder.newFile("log")
        val broker = ProcessBuilder(File(System.getProperty("java.home"), "bin/java").path, "-Djava.io.tmpdir=${folder.root.path}",
            "-cp", System.getProperty("java.class.path"), "at.rocworks.MonsterKt", "-config", file.path)
            .directory(folder.root).redirectErrorStream(true).redirectOutput(log).start()
        try {
            val end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
            while (!File(directory, "monstermq-SQLITE-archive.db").exists() || !File(directory, "monstermq-MONGODB-lastval.db").exists()) {
                assertTrue(log.readText(), broker.isAlive && System.nanoTime() < end)
                Thread.sleep(50)
            }
        } finally {
            broker.destroyForcibly().waitFor()
        }
    }

    @Test
    fun `every setting of an archive group is read back`() {
        val store = ArchiveConfigStoreSQLite("${folder.root.path}/monstermq.db")
        vertx.deployVerticle(SQLiteVerticle()).get()
        vertx.deployVerticle(store).get()
        val group = ArchiveGroup("Test", listOf("a/#", "b/+"), true, MessageStoreType.SQLITE, MessageArchiveType.POSTGRES, PayloadFormat.JSON,
            lastValRetentionStr = "1d", archiveRetentionStr = "30d", purgeIntervalStr = "2h", databaseConnectionName = "plant", redisDbNumber = 3,
            databaseConfig = JsonObject(), queueType = "DISK", queueSize = 5000, bulkSize = 100, bulkTimeoutMs = 50, queueDiskPath = "data/other",
            lastValReadOnly = true, archiveReadOnly = true)
        fun settings(group: ArchiveGroup) = listOf(group.name, group.topicFilter, group.retainedOnly, group.getLastValType(), group.getArchiveType(),
            group.payloadFormat, group.getLastValRetention(), group.getArchiveRetention(), group.getPurgeInterval(), group.getDatabaseConnectionName(),
            group.getRedisDbNumber(), group.queueType, group.queueSize, group.bulkSize, group.bulkTimeoutMs, group.queueDiskPath,
            group.lastValReadOnly, group.archiveReadOnly)

        store.saveArchiveGroup(group, enabled = true).get()
        assertEquals(settings(group), settings(store.getArchiveGroup("Test").get()!!.archiveGroup))
        assertEquals(settings(group), settings(store.getAllArchiveGroups().get().single().archiveGroup))
    }

    @Test
    fun `the directory of a database file is created when it is needed`() {
        vertx.deployVerticle(SQLiteVerticle()).get()
        val file = File(folder.root, "new/directory/test.db")
        SQLiteClient(vertx, file.path).executeUpdate("CREATE TABLE test (id INTEGER)").get()
        assertTrue(file.exists())
    }

    @Test
    fun `an archive group refuses an empty path`() {
        val config = JsonObject().put("SQLite", JsonObject().put("Path", ""))
        assertThrows(IllegalArgumentException::class.java) { ArchiveGroup.fromConfig(group, config) }
    }
}
