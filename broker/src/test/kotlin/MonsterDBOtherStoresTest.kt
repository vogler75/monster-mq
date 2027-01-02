package at.rocworks

import at.rocworks.agents.PostgresChatMemoryPersistence
import at.rocworks.data.AclRule
import at.rocworks.data.BrokerMessage
import at.rocworks.data.MqttSubscription
import at.rocworks.data.User
import at.rocworks.handlers.ArchiveGroup
import at.rocworks.stores.*
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.*
import at.rocworks.stores.postgres.PostgresDialect.PostgreSQL
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Future
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.time.Instant
import java.sql.DriverManager
import java.util.Collections
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

/** Sessions, queues, users and configuration in MonsterDB and in PostgreSQL. Their tables have fixed names. */
class MonsterDBOtherStoresTest(database: String) : MonsterDBStoreTest(database) {
    private val dialect = if (isMonsterDB) MonsterDB else PostgreSQL

    @Before
    fun dropTables() {
        listOf(
            "sessions", "subscriptions", "messagequeue", "usersacl", "users", "archiveconfigs", "databaseconnections", "deviceconfigs",
            "datacatalogrelations", "datacataloginstances", "datacatalogtypes", "kafka_queue", "kafka_offsets", "agent_chat_memory"
        ).forEach { table(it); sql("DROP TABLE IF EXISTS $it") }
    }

    private fun sessions() = SessionStorePostgres(url, user, password, dialect = dialect).also { deployAndWait(it) }
    private fun queue() = QueueStorePostgres(url, user, password, dialect = dialect).also { deployAndWait(it) }

    @Test
    fun everyStoreReportsItsType() {
        val type = if (isMonsterDB) "MONSTERDB" else "POSTGRES"
        assertEquals(type, sessions().getType().name)
        assertEquals(type, queue().getType().name)
        assertEquals(type, UserStorePostgres(url, user, password, vertx, dialect = dialect).getType().name)
        assertEquals(type, ArchiveConfigStorePostgres(url, user, password, dialect = dialect).getType())
    }

    @Test
    fun keepsSessionsAndSubscriptions() {
        val store = sessions()
        store.setClient("a", "n1", false, true, JsonObject().put("willDelayInterval", 5))
        store.setClient("clean", "n1", true, true, JsonObject())
        store.setLastWill("a", message("will", "bye"))
        val subscription = MqttSubscription("a", "x/#", MqttQoS.AT_LEAST_ONCE, true, 1, true, 7)
        store.addSubscriptions(listOf(subscription, MqttSubscription("gone", "y", MqttQoS.AT_MOST_ONCE)))
        store.iterateNodeClients("n1") { client, _, will, delay ->
            if (client == "a") assertEquals("will" to 5L, will!!.topicName to delay) else assertNull(will)
        }

        val other = sessions() // The tables exist already
        other.purgeSessions()
        assertFalse(other.isConnected("a"))
        assertFalse(other.isPresent("clean"))
        val found = mutableListOf<Any>()
        other.iterateSubscriptions { topic, client, qos, noLocal, handling, published, id -> found.add(listOf(topic, client, qos, noLocal, handling, published, id)) }
        assertEquals(listOf<Any>(listOf("x/#", "a", 1, true, 1, true, 7)), found)

        val deleted = mutableListOf<String>()
        other.delClient("a") { deleted.add(it.topicName) }
        assertEquals(listOf("x/#"), deleted)
        assertEquals(0, count("sessions") + count("subscriptions"))
    }

    @Test
    fun purgesMoreSessionsThanOneCommitAccepts() {
        val store = sessions()
        val info = "x".repeat(300)
        for (part in 0 until 5) sql(
            "INSERT INTO sessions (client_id, node_id, clean_session, connected, information) " +
                "SELECT 'c$part-' || i, 'n', i % 2 = 0, TRUE, CAST('{\"i\":\"$info\"}' AS JSONB) FROM generate_series(1, 15000) AS g(i)"
        )
        store.purgeSessions()
        assertEquals(37_500L to 0L, count("sessions") to count("sessions", "connected"))
    }

    @Test
    fun deliversQueuedMessagesOnce() {
        val store = queue()
        val messages = (1..1000).map { message("t/$it", "p$it") }
        store.enqueueMessages(messages.map { it to listOf("a", "b") })
        assertEquals(2000, store.countQueuedMessages())

        val fetched = mutableListOf<BrokerMessage>()
        while (true) fetched += store.fetchAndLockPendingMessages("a", 100).ifEmpty { break }
        assertEquals(messages.map { it.topicName }, fetched.map { it.topicName })
        store.updateDeliveryStates(fetched.take(20).mapIndexed { i, m -> DeliveryState("a", m.messageUuid, i + 1, 2) })
        store.resetInFlightMessages("a")
        val again = store.fetchPendingMessages("a", 21)
        assertEquals((1..20).map { it to 2 } + (0 to 0), again.map { it.messageId to it.deliveryStage })
        store.removeMessages(messages.take(999).map { "a" to it.messageUuid })
        assertEquals("t/1000", store.fetchNextPendingMessage("a")!!.topicName)
        store.deleteClientMessages("b")
        assertEquals(1, store.countQueuedMessages())
    }

    @Test
    fun clientsInParallelSkipNoMessages() {
        val stores = (1..8).map { queue() } // A queue uses its connection in one thread
        val fetched = Collections.synchronizedList(mutableListOf<String>())
        val messages = (1..600).map { message("t/$it", "x") }
        val writers = stores.take(4).mapIndexed { i, store -> thread { messages.filterIndexed { n, _ -> n % 4 == i }.chunked(10).forEach { part -> store.enqueueMessages(part.map { it to listOf("a") }) } } }
        val readers = stores.drop(4).map { store ->
            thread {
                val end = System.nanoTime() + 20_000_000_000
                while (fetched.size < messages.size && System.nanoTime() < end) {
                    val part = store.fetchAndLockPendingMessages("a", 20)
                    fetched += part.map { it.topicName }
                    store.removeMessages(part.map { "a" to it.messageUuid })
                }
            }
        }
        (writers + readers).forEach { it.join() }
        assertEquals("fetched twice", emptyMap<String, Int>(), fetched.groupingBy { it }.eachCount().filter { it.value > 1 })
        assertEquals(messages.size, fetched.size)
        assertEquals(0, stores[0].countQueuedMessages())
    }

    /** MonsterDB refuses every statement above 16 at the same time */
    @Test(timeout = 120_000)
    fun manyStoresWriteAtTheSameTime() {
        val queues = (1..20).map { queue() }
        val retained = (1..20).map { MessageStorePostgres(newTable("Lastval"), url, user, password, dialect = dialect).also { deployAndWait(it) } }
        val sessions = (1..5).map { sessions() }
        val size = ByteArray(200)
        val threads = queues.mapIndexed { q, store -> thread {
            repeat(50) { n -> store.enqueueMessages((1..20).map { message("$q/$n/$it", size) to listOf("a") }) }
        } } + retained.map { store -> thread {
            repeat(50) { n -> store.addAll((1..20).map { message("$n/$it", size) }); store.delAll(listOf("$n/1")) }
        } }
        val errors = Collections.synchronizedList(mutableListOf<String>())
        val readers = sessions.mapIndexed { s, store -> thread {
            repeat(50) { n ->
                val client = "$s/$n"
                store.setClient(client, "node", false, true, JsonObject())
                store.addSubscriptions(listOf(MqttSubscription(client, "t/$n", MqttQoS.AT_LEAST_ONCE)))
                if (!store.isPresent(client)) errors += "$client is not present"
                var deleted = 0
                if (n % 2 == 0) store.delClient(client) { deleted++ }
                if (deleted != 1 - n % 2) errors += "$client had $deleted subscriptions"
            }
        } } + thread {
            retained[0].addAll(listOf(message("x/1", "1")))
            repeat(200) {
                var found = 0
                retained[0].findMatchingMessages("x/#") { found++; true }
                if (found != 1 || retained[0].get("x/1") == null) errors += "retained message not found"
            }
            retained[0].delAll(listOf("x/1"))
        }
        (threads + readers).forEach { it.join() }
        assertEquals(emptyList<String>(), errors)
        assertEquals(125L to 125L, count("sessions") to count("subscriptions"))
        connect().use { connection ->
            val result = connection.createStatement().executeQuery("SELECT count(*), count(DISTINCT topic) FROM messagequeue")
            result.next()
            assertEquals(20_000L to 20_000L, result.getLong(1) to result.getLong(2))
        }
        retained.forEach { assertEquals(950, count(it.getName())) }
    }

    @Test
    fun aLargeMessageAfterOthersDoesNotBlockTheQueue() {
        val store = queue()
        listOf(7_500_000, 10_000_000, 10, 10).forEachIndexed { i, size -> store.enqueueMessages(listOf(message("t/$i", ByteArray(size)) to listOf("a"))) }
        val fetched = mutableListOf<String>()
        while (true) fetched += store.fetchAndLockPendingMessages("a", 100).ifEmpty { break }.map { it.topicName }
        assertEquals(listOf("t/0", "t/1", "t/2", "t/3"), fetched)
    }

    @Test
    fun queuesMoreThanOneCommitAccepts() {
        val store = queue()
        store.enqueueMessages((1..30).map { message("t/$it", ByteArray(1_000_000)) to listOf("a") })
        assertEquals(30, store.countQueuedMessages())
        if (isMonsterDB) { // Only the message that is too large is missing
            store.enqueueMessages(listOf(message("huge", ByteArray(17 shl 20)) to listOf("a"), message("small", "x") to listOf("a")))
            assertEquals(31, store.countQueuedMessages())
        }
        store.deleteClientMessages("a")
        assertEquals(0, store.countQueuedMessages())
    }

    @Test
    fun leavesOutOnlyWhatTheDatabaseNeverAccepts() {
        val store = queue()
        val longId = (1..8000).map { ('!'..'~').random() }.joinToString("") // Too long for an index of PostgreSQL
        val messages = (1..300).map { if (it == 77) message("nul/\u0000", "x") else if (it == 88) message("t/$it", ByteArray(17 shl 20)) else message("t/$it", ByteArray(100_000)) }
        store.enqueueMessages(messages.map { it to listOf("a", longId) })
        val expected = messages.map { it.topicName } - "nul/\u0000" - (if (isMonsterDB) setOf("t/88") else emptySet())
        fun topics(clientId: String) = store.fetchPendingMessages(clientId, 1000).map { it.topicName }
        assertEquals(expected, topics("a"))
        assertEquals(if (isMonsterDB) expected else emptyList(), topics(longId))
    }

    @Test
    fun writesInPartsUntilNoRowIsLeft() {
        val store = queue()
        store.enqueueMessages((1..30).map { message("t/$it", ByteArray(1_000_000)) to listOf("a") })
        connect().use { connection ->
            connection.autoCommit = false
            val sql = "UPDATE messagequeue SET read_ct = 7 WHERE msg_id IN (SELECT msg_id FROM messagequeue WHERE read_ct <> 7 LIMIT ?)"
            assertEquals(30, writeInParts(connection, dialect, sql))
        }
        assertEquals(30, count("messagequeue", "read_ct = 7"))
    }

    @Test
    fun purgesExpiredMessages() {
        val store = queue()
        fun expiring(seconds: Long) = BrokerMessage(topicName = "t/$seconds", payload = ByteArray(1), qosLevel = 1, isRetain = false, clientId = "c", time = Instant.now().minusSeconds(10), messageExpiryInterval = seconds)
        store.enqueueMessages(listOf(expiring(1), expiring(1000), message("t/0", "x")).map { it to listOf("a") })
        assertEquals(1, store.purgeExpiredMessages())
        assertEquals(listOf("t/1000", "t/0"), store.fetchPendingMessages("a", 9).map { it.topicName })
    }

    @Test
    fun keepsUsersAndRules() {
        val store = UserStorePostgres(url, user, password, vertx, dialect = dialect)
        assertTrue(store.init().await())
        assertTrue(store.createUser(User("u", "hash", isAdmin = true)).await())
        assertFalse(store.createUser(User("u", "hash")).await())
        assertFalse(store.createAclRule(AclRule("", "nobody", "a/#")).await())
        assertTrue(store.createAclRule(AclRule("", "u", "a/#", canSubscribe = true, priority = 3)).await())
        val rule = store.getUserAclRules("u").await().single()
        assertTrue(store.updateAclRule(rule.copy(canPublish = true)).await())
        val (users, rules) = store.loadAllUsersAndAcls().await()
        assertEquals("u" to true, users.single().let { it.username to it.isAdmin })
        assertEquals(Triple("a/#", true, 3), rules.single().let { Triple(it.topicPattern, it.canPublish, it.priority) })
        assertTrue(store.deleteUser("u").await())
        assertEquals(0, count("usersacl"))
        store.close().await()
    }

    @Test
    fun keepsArchiveGroupsAndConnections() {
        val store = ArchiveConfigStorePostgres(url, user, password, dialect = dialect).also { deployAndWait(it) }
        val group = ArchiveGroup("g", listOf("a/#"), false, MessageStoreType.MONSTERDB, MessageArchiveType.MONSTERDB, databaseConnectionName = "c", databaseConfig = JsonObject())
        repeat(2) { assertTrue(store.saveArchiveGroup(group, it == 1).await()) }
        assertTrue(store.saveDatabaseConnection(DatabaseConnectionConfig("c", DatabaseConnectionType.MONSTERDB, "jdbc:x", "u", "p")).await())
        val saved = store.getAllArchiveGroups().await().single()
        assertEquals(true to MessageArchiveType.MONSTERDB, saved.enabled to saved.archiveGroup.getArchiveType())
        assertEquals(DatabaseConnectionType.MONSTERDB, store.getDatabaseConnection("c").await()!!.type)
        assertTrue(store.deleteArchiveGroup("g").await() && store.deleteDatabaseConnection("c").await())
        assertFalse(store.deleteArchiveGroup("g").await())
    }

    @Test
    fun keepsDevicesAndMigratesOldTables() {
        sql("CREATE TABLE deviceconfigs (name VARCHAR(255) PRIMARY KEY, namespace VARCHAR(255) NOT NULL, node_id VARCHAR(255) NOT NULL, config JSONB NOT NULL, enabled BOOLEAN DEFAULT TRUE, created_at TIMESTAMP, updated_at TIMESTAMP)")
        if (!isMonsterDB) sql("ALTER TABLE deviceconfigs ADD CONSTRAINT deviceconfigs_namespace_key UNIQUE (namespace)")
        repeat(2) {
            val store = DeviceConfigStorePostgres(vertx, url, user, password, dialect = dialect)
            store.initialize().await()
            for (name in listOf("d1", "d2")) store.saveDevice(DeviceConfig(name, "same", "n", JsonObject().put("a", it), type = "MQTT-Client")).await()
            assertEquals(listOf("d1", "d2"), store.getDevicesByType("MQTT-Client").await().map { d -> d.name }.sorted())
            assertEquals(it, store.getDevice("d1").await()!!.config.getInteger("a"))
            assertFalse(store.toggleDevice("d2", false).await()!!.enabled)
            assertEquals(listOf("d1"), store.getEnabledDevicesByNode("n").await().map { d -> d.name })
            assertEquals(1, store.importConfigs(listOf(mapOf("name" to "d3", "namespace" to "x", "nodeId" to "n", "config" to mapOf("b" to 1)))).await().imported)
            assertTrue(store.deleteDevice("d3").await())
            store.close().await()
        }
    }

    @Test
    fun keepsTheDataCatalog() {
        val store = DataCatalogStorePostgres(url, user, password, dialect = dialect)
        Future.future<Void> { p -> vertx.runOnContext { store.initialize().onComplete(p) } }.await()
        repeat(2) { store.saveType(DataCatalogType("t", "ns", "T$it", null, JsonObject().put("a", 1), null)).await() }
        for (i in listOf("i", "j")) store.saveInstance(DataCatalogInstance(i, "t", i, "", JsonObject())).await()
        store.saveRelation(DataCatalogRelation("i", "j", "r")).await()
        assertEquals("T1", store.getType("t").await()!!.name)
        assertEquals(1, store.getRelations("i", null, null).await().size)
        assertTrue(store.deleteInstance("i").await())
        assertEquals(listOf("j"), store.getInstances("t").await().map { it.id })
        store.close().await()
    }

    @Test
    fun keepsAKafkaStream() {
        val store = KafkaQueueStorePostgres(url, user, password, dialect = dialect).also { deployAndWait(it) }
        store.enqueue((1..20).map { message("k", ByteArray(if (isMonsterDB) 1_000_000 else 10), noon.plusSeconds(it.toLong())) }).await()
        val first = store.fetch("k", 0, 100).await()
        assertEquals(20, first.size)
        assertEquals(first.map { it.first }.sorted().distinct(), first.map { it.first })
        assertEquals(first.first().first to first.last().first, store.getEarliestOffset("k").await() to store.getLatestOffset("k").await().let { if (it > first.last().first) it - 1 else it })
        repeat(2) { store.commitOffset("g", "k", 0, 5L + it).await() }
        assertEquals(6L, store.getOffset("g", "k", 0).await())
        assertEquals(10, store.pruneExpired(noon.plusSeconds(11).toEpochMilli()).await())
        assertTrue(store.deleteConsumerGroup("g").await())
    }

    @Test
    fun keepsTheMemoryOfAgents() {
        val store = PostgresChatMemoryPersistence(url, user, password, dialect = dialect)
        store.init(vertx).await()
        val json = """[{"type":"USER","contents":[{"type":"TEXT","text":"hi"}]}]"""
        repeat(2) { store.saveMessages("agent", "s", json, 1) }
        assertEquals(1, store.loadMessages("agent", "s")!!.size)
        store.deleteMessages("agent", "s")
        assertNull(store.loadMessages("agent", "s"))
        store.close()
    }

    @Test
    fun usersSurviveALostConnection() {
        if (!isMonsterDB) return // The user store of PostgreSQL keeps the connection of the start
        TcpLink(port).use { link ->
            val store = UserStorePostgres(urlWithPort(link.port), user, password, vertx, dialect = dialect)
            assertTrue(store.init().await())
            assertTrue(store.createUser(User("u", "hash")).await())
            link.interrupt()
            assertTrue("An empty list would reject everybody", store.loadAllUsersAndAcls().toCompletionStage().toCompletableFuture().handle { _, e -> e != null }.get(20, TimeUnit.SECONDS))
            link.restore()
            assertEquals(1, store.loadAllUsersAndAcls().await().first.size)
            assertTrue(store.createUser(User("v", "hash")).await())
            store.close().await()
        }
    }

    @Test
    fun aNodeThatIsReadOnlyIsNotUsable() {
        DriverManager.getConnection(MonsterDB.connectionUrl(url), user, password).use { connection ->
            connection.autoCommit = false
            assertTrue(MonsterDB.isUsable(connection))
            connection.isReadOnly = true
            connection.createStatement().use { it.execute("SELECT 1") }
            assertTrue("PostgreSQL has no such check", PostgreSQL.isUsable(connection))
            assertFalse(MonsterDB.isUsable(connection))
            assertTrue(connection.isClosed)
        }
        DriverManager.getConnection(MonsterDB.connectionUrl(MonsterDB.readOnlyUrl(url)), user, password).use { connection ->
            connection.autoCommit = false
            connection.isReadOnly = true
            connection.createStatement().use { it.execute("SELECT 1") }
            assertTrue("A store that only reads can use it", MonsterDB.isUsable(connection))
        }
    }
}
