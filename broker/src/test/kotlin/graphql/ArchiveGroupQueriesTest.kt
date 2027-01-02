package at.rocworks.graphql

import at.rocworks.Monster
import at.rocworks.auth.UserManager
import at.rocworks.devices.opcuaserver.OpcUaServerDataType
import at.rocworks.extensions.graphql.ArchiveGroupResolver
import at.rocworks.extensions.graphql.DataFormat
import at.rocworks.extensions.graphql.GraphQLAuthContext
import at.rocworks.handlers.ArchiveHandler
import at.rocworks.handlers.MessageHandler
import at.rocworks.stores.DatabaseConnectionType
import at.rocworks.stores.MessageArchiveType
import at.rocworks.stores.MessageStoreMemory
import at.rocworks.stores.MessageStoreType
import at.rocworks.stores.PayloadFormat
import at.rocworks.stores.devices.FlowInputType
import at.rocworks.stores.devices.Plc4xAddressMode
import at.rocworks.stores.devices.Plc4xPublishFormat
import at.rocworks.stores.devices.WinCCOaMessageFormat
import at.rocworks.stores.devices.WinCCUaAddressType
import at.rocworks.stores.devices.WinCCUaMessageFormat
import at.rocworks.stores.sqlite.SQLiteVerticle
import graphql.GraphQL
import graphql.language.EnumTypeDefinition
import graphql.schema.idl.FieldWiringEnvironment
import graphql.schema.idl.MockedWiringFactory
import graphql.schema.idl.RuntimeWiring
import graphql.schema.idl.SchemaGenerator
import graphql.schema.idl.SchemaParser
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import org.mockito.Mockito
import java.io.File
import java.util.concurrent.TimeUnit

/** Archive groups and database connections through the GraphQL API, without a database */
class ArchiveGroupQueriesTest {
    @get:Rule
    val folder = TemporaryFolder()

    private val vertx = Vertx.vertx()
    private val singleton = Monster::class.java.getDeclaredField("singleton").apply { isAccessible = true }
    private val previousMonster = singleton.get(null)

    private fun <T> Future<T>.get(): T = toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)

    @Before
    fun setUp() {
        singleton.set(null, Mockito.mock(Monster::class.java)) // Not clustered
    }

    @After
    fun tearDown() {
        vertx.close().get()
        singleton.set(null, previousMonster)
    }

    private val schema = SchemaParser().parse(
        File(javaClass.classLoader.getResource("schema-types.graphqls")!!.toURI()).parentFile
            .listFiles { file -> file.name.matches(Regex("schema-.*\\.graphqls")) }!!.joinToString("\n") { it.readText() }
    )

    @Test
    fun `the schema has every value that the API can return for an enum`() {
        for (entries in listOf(
            MessageStoreType.entries, MessageArchiveType.entries, DatabaseConnectionType.entries, PayloadFormat.entries, DataFormat.entries,
            FlowInputType.entries, OpcUaServerDataType.entries, Plc4xAddressMode.entries, Plc4xPublishFormat.entries,
            WinCCOaMessageFormat.entries, WinCCUaAddressType.entries, WinCCUaMessageFormat.entries
        )) {
            val type = entries.first().declaringJavaClass.simpleName
            val values = (schema.getTypeOrNull(type) as EnumTypeDefinition).enumValueDefinitions.map { it.name }
            assertEquals(type, emptyList<String>(), entries.map { it.name } - values)
        }
    }

    @Test
    fun `groups and connections of the type MONSTERDB`() {
        val url = "jdbc:postgresql://127.0.0.1:1/monstermq" // Nothing listens there
        val config = JsonObject().put("ConfigStoreType", "SQLITE").put("SQLite", JsonObject().put("Path", folder.root.path))
            .put("MonsterDB", JsonObject().put("Url", url).put("User", "user").put("Pass", "secret"))
        vertx.deployVerticle(SQLiteVerticle()).get()
        val messageHandler = MessageHandler(MessageStoreMemory("Retained"), emptyList())
        vertx.deployVerticle(messageHandler).get()
        val handler = ArchiveHandler(vertx, config, null, null)
        handler.initialize().get()
        handler.setMessageHandler(messageHandler)

        val resolver = ArchiveGroupResolver(vertx, handler, GraphQLAuthContext(UserManager(config)))
        val graphQL = GraphQL.newGraphQL(SchemaGenerator().makeExecutableSchema(schema, RuntimeWiring.newRuntimeWiring()
            .wiringFactory(object : MockedWiringFactory() {
                override fun providesDataFetcher(environment: FieldWiringEnvironment) = false
            })
            .type("Query") { it.dataFetcher("archiveGroups", resolver.archiveGroups()).dataFetcher("databaseConnections", resolver.databaseConnections()) }
            .type("Mutation") { it.dataFetcher("archiveGroup") { emptyMap<String, Any>() } }
            .type("ArchiveGroupMutations") {
                it.dataFetcher("create", resolver.createArchiveGroup()).dataFetcher("enable", resolver.enableArchiveGroup())
                    .dataFetcher("disable", resolver.disableArchiveGroup()).dataFetcher("createDatabaseConnection", resolver.createDatabaseConnection())
            }
            .build())).build()

        fun execute(query: String): Any {
            val result = graphQL.executeAsync { it.query(query) }.get(20, TimeUnit.SECONDS)
            assertEquals(query, emptyList<Any>(), result.errors)
            return result.getData<Map<String, Any>>()!!.values.single()
        }
        fun mutation(call: String): Pair<Boolean, String> {
            val result = (execute("mutation { archiveGroup { result: $call { success message } } }") as Map<*, *>)["result"] as Map<*, *>
            return result["success"] as Boolean to result["message"] as String
        }
        fun create(name: String, lastVal: String, archive: String, connection: String) =
            mutation("""create(input: {name: "$name", topicFilter: ["test/#"], lastValType: $lastVal, archiveType: $archive, databaseConnectionName: "$connection"})""")
        fun saveConnection(name: String, more: String = "") =
            mutation("""createDatabaseConnection(input: {name: "$name", type: MONSTERDB, url: "$url"$more})""")

        assertEquals(true, create("WithDefault", "MONSTERDB", "MONSTERDB", "Default").first)
        assertEquals(true, saveConnection("Saved", """, username: "user", password: "secret"""").first)
        assertEquals(true, saveConnection("WithSchema", """, schema: "test"""").first)
        assertEquals(true, create("WithSaved", "NONE", "MONSTERDB", "Saved").first)
        assertEquals(true, create("WithSchema", "MONSTERDB", "MONSTERDB", "WithSchema").first)
        assertEquals(false to "Selected database connection 'Saved' is MONSTERDB, but POSTGRES is required", create("Other", "NONE", "POSTGRES", "Saved"))
        assertEquals(
            false to "A database connection can only be selected for PostgreSQL, CrateDB, QuestDB, MongoDB, SQLite, or MonsterDB storage",
            create("Other", "MEMORY", "NONE", "Saved")
        )

        assertEquals(true, mutation("""enable(name: "WithSaved")""").first) // The database is not there, so it connects in the background
        assertEquals(
            false to "Failed to start archive group 'WithSchema': Archive group 'WithSchema' cannot use MONSTERDB: MonsterDB has no schemas. " +
                    "Remove the schema, and use a database of its own to separate the tables",
            mutation("""enable(name: "WithSchema")""")
        )

        val fields = listOf("name", "enabled", "deployed", "lastValType", "archiveType", "databaseConnectionName")
        assertEquals(
            listOf(
                listOf("WithDefault", false, false, "MONSTERDB", "MONSTERDB", "Default"),
                listOf("WithSaved", true, true, "NONE", "MONSTERDB", "Saved"),
                listOf("WithSchema", false, false, "MONSTERDB", "MONSTERDB", "WithSchema")
            ),
            JsonArray(execute("{ archiveGroups { ${fields.joinToString(" ")} } }") as List<*>)
                .map { group -> fields.map { (group as JsonObject).getValue(it) } }.filter { it[0] != "Default" }.sortedBy { it[0].toString() }
        )
        assertEquals(
            listOf("Default MONSTERDB $url true", "Saved MONSTERDB $url false", "WithSchema MONSTERDB $url false"),
            JsonArray(execute("{ databaseConnections(type: MONSTERDB) { name type url readOnly } }") as List<*>)
                .map { (it as JsonObject).run { "${getString("name")} ${getString("type")} ${getString("url")} ${getBoolean("readOnly")}" } }.sorted()
        )
        assertEquals(true, mutation("""disable(name: "WithSaved")""").first)
    }
}
