package at.rocworks

import at.rocworks.handlers.ArchiveGroup
import at.rocworks.handlers.ArchiveHandler
import at.rocworks.stores.MessageArchiveType
import at.rocworks.stores.MessageStoreType
import at.rocworks.stores.sqlite.ArchiveConfigStoreSQLite
import at.rocworks.stores.sqlite.SQLiteVerticle
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.util.concurrent.TimeUnit

class ArchiveHandlerDatabaseConfigTest {
    @get:Rule
    val folder = TemporaryFolder()

    private val vertx = Vertx.vertx()

    @After
    fun tearDown() {
        vertx.close().toCompletionStage().toCompletableFuture().get()
    }

    private fun <T> Future<T>.get(): T = toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)

    private fun databaseConfig(config: JsonObject) =
        ArchiveHandler(vertx, config, null, null).createDatabaseConfig()

    @Test
    fun passesEveryConfiguredDatabaseSection() {
        val config = JsonObject()
        listOf("Postgres", "CrateDB", "QuestDB", "MongoDB", "SQLite", "MonsterDB", "Kafka").forEach {
            config.put(it, JsonObject().put("Marker", it))
        }

        assertEquals(config, databaseConfig(config))
    }

    @Test
    fun questDbArchiveGroupUsesYamlSectionWithoutNamedConnection() {
        val questDb = JsonObject().put("Url", "ws::addr=localhost:9000;")
        val group = JsonObject()
            .put("Name", "History")
            .put("ArchiveType", "QUESTDB")

        // Throws if the QuestDB section is missing from the database configuration.
        val archiveGroup = ArchiveGroup.fromConfig(group, databaseConfig(JsonObject().put("QuestDB", questDb)))

        assertEquals(MessageArchiveType.QUESTDB, archiveGroup.getArchiveType())
    }

    @Test
    fun monsterDbArchiveGroupUsesYamlSectionWithoutNamedConnection() {
        val monsterDb = JsonObject().put("Url", "jdbc:postgresql://localhost:5432/monstermq")
        val group = JsonObject().put("Name", "History").put("LastValType", "MONSTERDB").put("ArchiveType", "MONSTERDB")

        val archiveGroup = ArchiveGroup.fromConfig(group, databaseConfig(JsonObject().put("MonsterDB", monsterDb)))

        assertEquals(MessageStoreType.MONSTERDB, archiveGroup.getLastValType())
        assertEquals(MessageArchiveType.MONSTERDB, archiveGroup.getArchiveType())
        for ((section, error) in listOf(null to "(Url)", JsonObject() to "(Url)", monsterDb.copy().put("Schema", "s") to "has no schemas")) {
            for (type in listOf("LastValType", "ArchiveType")) {
                val config = JsonObject().apply { section?.let { put("MonsterDB", it) } }
                val single = JsonObject().put("Name", "History").put(type, "MONSTERDB")
                val message = assertThrows(IllegalArgumentException::class.java) { ArchiveGroup.fromConfig(single, databaseConfig(config)) }.message!!
                assertTrue(message, error in message && "cannot use MONSTERDB" in message)
            }
        }
    }

    @Test
    fun skipsGroupWithoutItsSectionAtStart() {
        val config = JsonObject().put("ConfigStoreType", "SQLITE").put("SQLite", JsonObject().put("Path", folder.root.path))
        val group = JsonObject().put("Name", "History").put("ArchiveType", "QUESTDB").put("DatabaseConnectionName", "Default")
        val questDb = JsonObject().put("QuestDB", JsonObject().put("Url", "ws::addr=localhost:9000;"))
        val store = ArchiveConfigStoreSQLite("${folder.root.path}/monstermq.db")
        vertx.deployVerticle(SQLiteVerticle()).get()
        vertx.deployVerticle(store).get()
        store.saveArchiveGroup(ArchiveGroup.fromConfig(group, questDb), enabled = true).get()

        // The section QuestDB was removed since then
        val started = ArchiveHandler(vertx, config, null, null).initialize().get()

        assertEquals(listOf("Default"), started.map { it.name })
    }

    @Test
    fun omitsUnconfiguredSections() {
        assertFalse(databaseConfig(JsonObject()).containsKey("QuestDB"))
    }
}
