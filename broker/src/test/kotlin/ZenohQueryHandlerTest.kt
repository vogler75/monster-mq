package at.rocworks.bus

import at.rocworks.stores.IMessageStore
import io.vertx.core.json.JsonObject
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.query.Query
import io.zenoh.query.ReplyKeyExpr
import io.zenoh.query.Selector
import org.junit.Assert.assertEquals
import org.junit.Test
import java.util.logging.Level
import java.util.logging.Logger

/**
 * An exception in the callback of a query makes zenoh-java free the query twice, which can crash the process. The
 * first keys here cannot be sent with zenoh-java; the Python suite sends one to a complete broker.
 */
class ZenohQueryHandlerTest {
    /** A query as it arrives from the network. Without its native part every answer fails. */
    private fun query(key: String): Query {
        val constructor = KeyExpr::class.java.declaredConstructors.single { it.parameterCount == 2 }
        val keyExpr = constructor.newInstance(key, null) as KeyExpr
        return Query::class.java.declaredConstructors.single { it.parameterCount == 7 }
            .newInstance(keyExpr, Selector(keyExpr), null, null, null, ReplyKeyExpr.MATCHING_QUERY, null) as Query
    }

    @Test
    fun `no query makes the callback fail`() {
        val logger = Logger.getAnonymousLogger().apply { level = Level.OFF }
        val limits = ZenohQueryHandler.Limits(JsonObject())
        val handler = ZenohQueryHandler("a", "run", "", "r", listOf("#"), { true }, { emptyList<IMessageStore>() }, limits, logger)
        val subscription = KeyExpr.tryFrom("r/**")
        val compared = mutableListOf<String>()

        listOf("r/\uD83D\uDE00", "r/*/\uD83D\uDE00", "r/a\u0000b", "r/" + "x".repeat(65_535), "**/".repeat(5) + "x", "r/x").forEach { key ->
            handler.handle(query(key)) { compared.add(key); subscription.intersects(it) }
        }
        assertEquals(listOf("r/x"), compared)

        handler.handle(query("r/x")) { error("broken") }
        handler.close()
        handler.handle(query("r/x")) { true }
    }
}
