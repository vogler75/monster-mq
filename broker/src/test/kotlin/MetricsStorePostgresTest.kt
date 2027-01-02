package at.rocworks

import at.rocworks.stores.MetricKind
import at.rocworks.stores.MetricsStoreType
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.MetricsStorePostgres
import at.rocworks.stores.postgres.PostgresDialect
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.time.Instant
import java.util.concurrent.TimeUnit

/** Metrics as a time series in MonsterDB and as a table in PostgreSQL */
class MetricsStorePostgresTest(database: String) : MonsterDBStoreTest(database) {
    @Before
    fun dropTable() {
        table("metrics")
        sql("DROP TABLE IF EXISTS metrics")
    }

    private fun metrics() = MetricsStorePostgres("metrics", url, user, password, dialect = if (isMonsterDB) MonsterDB else PostgresDialect.PostgreSQL)
        .also { it.startStore(vertx).await() }

    @Test
    fun keepsMetrics() {
        var store = metrics()
        assertEquals(if (isMonsterDB) MetricsStoreType.MONSTERDB else MetricsStoreType.POSTGRES, store.getType())
        val now = Instant.parse("2026-11-10T12:00:00.123Z")
        for (i in 0..3) store.storeMetrics(MetricKind.SESSION, now.plusSeconds(i.toLong()), "c", JsonObject().put("messagesIn", i)).await()
        store.storeMetrics(MetricKind.SESSION, now, "", JsonObject().put("messagesIn", 9)).await()
        store.storeMetrics(MetricKind.BROKER, now, "c", JsonObject()).await()
        store.stopStore().await()

        store = metrics()
        val history = store.getMetricsHistory(MetricKind.SESSION, "c", now, now.plusSeconds(9), null, 2).await()
        assertEquals(listOf(now.plusSeconds(3) to 3, now.plusSeconds(2) to 2), history.map { it.first to it.second.getInteger("messagesIn") }.sortedByDescending { it.first })
        assertEquals(3, store.getLatestMetrics(MetricKind.SESSION, "c", now, null, null).await().getInteger("messagesIn"))
        assertEquals(9, store.getLatestMetrics(MetricKind.SESSION, "", now, null, null).await().getInteger("messagesIn"))
        // A value with the same time replaces the old one
        store.storeMetrics(MetricKind.SESSION, now, "c", JsonObject().put("messagesIn", 7)).await()
        assertEquals(listOf(7), store.getMetricsHistory(MetricKind.SESSION, "c", now, now, null, 9).await().map { it.second.getInteger("messagesIn") })
        assertEquals(4L, store.purgeOldMetrics(now.plusSeconds(2)).await())
        assertEquals(2, count("metrics"))
        store.stopStore().await()
    }

    @Test
    fun metricsNeedATimeSeries() {
        if (!isMonsterDB) return
        sql("CREATE TABLE metrics (\"timestamp\" TIMESTAMPTZ PRIMARY KEY, metric_type TEXT, identifier TEXT, metrics JSONB)")
        val store = metrics() // Does not fail, otherwise the broker would not start
        assertTrue(store.storeMetrics(MetricKind.BROKER, noon, "n", JsonObject()).toCompletionStage().toCompletableFuture().handle { _, e -> e != null }.get(10, TimeUnit.SECONDS))
        assertEquals(0, count("metrics"))
        sql("DROP TABLE metrics")
        waitUntil("connected after the table is gone") { store.storeMetrics(MetricKind.BROKER, noon, "n", JsonObject()).toCompletionStage().toCompletableFuture().handle { _, e -> e == null }.get(10, TimeUnit.SECONDS) }
        assertNotNull(store.getLatestMetrics(MetricKind.BROKER, "n", noon, noon, null).await())
        store.stopStore().await()
    }
}
