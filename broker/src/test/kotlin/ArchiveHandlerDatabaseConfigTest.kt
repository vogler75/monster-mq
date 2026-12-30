package at.rocworks

import at.rocworks.handlers.ArchiveGroup
import at.rocworks.handlers.ArchiveHandler
import at.rocworks.stores.MessageArchiveType
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Test

class ArchiveHandlerDatabaseConfigTest {
    private val vertx = Vertx.vertx()

    @After
    fun tearDown() {
        vertx.close().toCompletionStage().toCompletableFuture().get()
    }

    private fun databaseConfig(config: JsonObject) =
        ArchiveHandler(vertx, config, null, null).createDatabaseConfig()

    @Test
    fun passesEveryConfiguredDatabaseSection() {
        val config = JsonObject()
        listOf("Postgres", "CrateDB", "QuestDB", "MongoDB", "SQLite", "Kafka").forEach {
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
    fun omitsUnconfiguredSections() {
        assertFalse(databaseConfig(JsonObject()).containsKey("QuestDB"))
    }
}
