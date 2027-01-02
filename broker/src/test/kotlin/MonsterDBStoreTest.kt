package at.rocworks

import at.rocworks.data.BrokerMessage
import io.vertx.core.Future
import io.vertx.core.Verticle
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.BeforeClass
import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import java.net.URI
import java.sql.Connection
import java.sql.DriverManager
import java.time.Instant
import java.util.concurrent.TimeUnit

/**
 * Base of the tests with a MonsterDB. PostgreSQL gets the same data, so the tests also say what is different there.
 *
 * They run if MONSTERMQ_TEST_MONSTERDB_URL (jdbc:postgresql://..) is set, with optional MONSTERMQ_TEST_MONSTERDB_USER and
 * MONSTERMQ_TEST_MONSTERDB_PASSWORD. For PostgreSQL the variables are the ones of [MessageArchiveAggregationTest].
 */
@RunWith(Parameterized::class)
abstract class MonsterDBStoreTest(private val database: String) {
    protected val isMonsterDB = database == "MONSTERDB"
    protected val url = env("URL")!!
    protected val user = env("USER") ?: ""
    protected val password = env("PASSWORD") ?: ""
    protected val port get() = URI(url.removePrefix("jdbc:")).port
    protected val noon: Instant = Instant.parse("2026-11-10T12:00:00Z")

    protected val vertx: Vertx = Vertx.vertx()
    private val tables = mutableSetOf<String>()

    private fun env(name: String) = System.getenv("MONSTERMQ_TEST_${database}_$name")?.ifBlank { null }

    @After
    fun tearDown() {
        vertx.close().toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
        tables.forEach { sql("DROP TABLE IF EXISTS $it") }
    }

    /** The name of a table that is dropped after the test */
    protected fun newTable(suffix: String = "") = "Test${System.nanoTime()}$suffix".also { tables.add(it) }

    /** A table with a fixed name that is dropped after the test */
    protected fun table(name: String) { tables.add(name) }

    protected fun urlWithPort(port: Int) = url.replace("//${URI(url.removePrefix("jdbc:")).authority}", "//127.0.0.1:$port")

    protected fun deploy(store: Verticle) {
        vertx.deployVerticle(store)
    }

    protected fun deployAndWait(store: Verticle) {
        vertx.deployVerticle(store).toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
    }

    protected fun <T> Future<T>.await(): T = toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS)

    protected fun count(table: String, condition: String = "TRUE") =
        connect().use { c -> c.createStatement().executeQuery("SELECT count(*) FROM $table WHERE $condition").let { it.next(); it.getLong(1) } }

    protected fun waitUntil(what: String, condition: () -> Boolean) {
        val end = System.nanoTime() + 20_000_000_000
        while (!condition()) {
            assertTrue("Not $what", System.nanoTime() < end)
            Thread.sleep(20)
        }
    }

    protected fun message(topic: String, payload: ByteArray, time: Instant = noon) =
        BrokerMessage(topicName = topic, payload = payload, qosLevel = 1, isRetain = false, clientId = "client", time = time)

    protected fun message(topic: String, payload: String, time: Instant = noon) = message(topic, payload.toByteArray(), time)

    protected fun sql(statement: String) = connect().use { it.createStatement().use { s -> s.execute(statement) } }

    protected fun connect(): Connection = DriverManager.getConnection(url, user, password)

    companion object {
        @JvmStatic
        @Parameterized.Parameters(name = "{0}")
        fun databases() = listOf("MONSTERDB", "POSTGRES").filterIndexed { i, name -> i == 0 || !System.getenv("MONSTERMQ_TEST_${name}_URL").isNullOrBlank() }

        @JvmStatic
        @BeforeClass
        fun needsDatabase() = assumeTrue("MONSTERMQ_TEST_MONSTERDB_URL not set", !System.getenv("MONSTERMQ_TEST_MONSTERDB_URL").isNullOrBlank())
    }
}
