package at.rocworks

import at.rocworks.data.TopicTree
import at.rocworks.stores.IMessageArchiveExtended
import at.rocworks.stores.PayloadFormat
import at.rocworks.stores.monsterdb.MessageArchiveMonsterDB
import at.rocworks.stores.postgres.MessageArchivePostgres
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit
import java.util.Base64
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import kotlin.random.Random

/** The archive in MonsterDB and in PostgreSQL */
class MessageArchiveMonsterDBTest(database: String) : MonsterDBStoreTest(database) {
    private fun open(
        format: PayloadFormat = PayloadFormat.DEFAULT, name: String = newTable("Archive"), port: Int? = null
    ): IMessageArchiveExtended {
        val url = if (port == null) url else urlWithPort(port)
        return if (isMonsterDB) MessageArchiveMonsterDB(name, url, user, password, format).also(::deploy)
        else MessageArchivePostgres(name, url, user, password, format).also(::deploy)
    }

    private fun archive(format: PayloadFormat = PayloadFormat.DEFAULT) = open(format).also {
        waitUntil("connected") { it.getConnectionStatus() }
        assertTrue(runBlocking { it.createTable() })
        assertTrue(runBlocking { it.tableExists() })
    }

    private fun IMessageArchiveExtended.rows(filter: String = "#", limit: Int = 100_000) =
        getHistory(filter, null, null, limit).map { it as JsonObject }

    private fun IMessageArchiveExtended.payloads(filter: String = "#") = rows(filter).map { it.getString("payload") }

    @Test
    fun keepsEveryKindOfPayload() {
        val binary = byteArrayOf(0, -1, 1)
        val large = """{"text":"${"x".repeat(1_500_000)}"}""" // MonsterDB has a limit of 1 MiB for JSON
        val deep = "[".repeat(100) + "]".repeat(100) // and of 64 levels
        val texts = listOf(
            "42", "-2.5e1", "1e-15", "007", "text", "ä€😀", "true", "null", "\"text\"", "NaN", "Infinity", "-Infinity", "1e999",
            "{\"a\":NaN}", "{broken", "\n", "\u0000"
        )
        val objects = listOf("""{"a":1,"b":{"c":"ä€😀"}}""", """{"a":"\\u0000"}""", large)
        // PostgreSQL rejects these in a column with JSON, and with them all other messages of the same block
        val special = if (isMonsterDB) listOf("""{"a":"\u0000"}""", """{"a":"\ud800"}""") else emptyList()
        for (format in PayloadFormat.entries) {
            val archive = archive(format)
            val messages = (texts + objects + special + deep).mapIndexed { i, text -> message("t/$i", text) } +
                    message("binary", binary) + message("empty", "")
            archive.addHistory(messages)

            val rows = archive.rows().associateBy { it.getString("topic") }
            assertEquals(messages.size, rows.size)
            texts.forEachIndexed { i, text ->
                val want = if (format == PayloadFormat.JSON) listOf(text, text.toDoubleOrNull()?.takeIf { it.isFinite() }?.toBigDecimal()?.toPlainString()) else listOf(text)
                val payload = rows["t/$i"]!!.getString("payload")
                if (text == "1e999" && format == PayloadFormat.JSON) assertEquals(1000, payload.length)
                else assertTrue("$format $text: $payload", payload in want || payload.toDoubleOrNull() == text.toDoubleOrNull() && text !in listOf("NaN"))
            }
            (objects + special).forEachIndexed { i, text ->
                val want = JsonObject(String(text.toByteArray()))
                val payload = rows["t/${texts.size + i}"]!!.getJsonObject("payload")
                assertEquals("$format ${text.take(50)}", want.toString().replace("\ud800", "?"), payload.toString().replace("\ud800", "?"))
            }
            assertEquals(deep, rows["t/${messages.size - 3}"]!!.getJsonArray("payload").toString())
            assertArrayEquals(binary, Base64.getDecoder().decode(rows["binary"]!!.getString("payload_base64")))
            assertFalse(rows["empty"]!!.containsKey("payload") || rows["empty"]!!.containsKey("payload_base64"))
            assertEquals(setOf(1), rows.values.map { it.getInteger("qos") }.toSet())
            assertEquals(setOf("client"), rows.values.map { it.getString("client_id") }.toSet())
            assertEquals(setOf(noon.toEpochMilli()), rows.values.map { it.getLong("timestamp") }.toSet())
        }
    }

    @Test
    fun findsTopicsByFilter() {
        val archive = archive()
        val topics = listOf(
            "a", "a/", "a/b", "a/b/c", "a/bc", "ab", "a_b", "a_b/c", "a%b", "a%b/c", "aXb", "aXb/c", "/a", "/", "//", "A/b",
            "a\\b", "a\\b/c", "a.b/c", "a*b/c", "a(b/c", "a[b]/c", "a{2}/c", "aa/c", "a|b/c", "a^b/c", "a\$b/c", "ä/ö", "a'b/c",
            "a/\nb", "a\nb/c", "x/1/y", "x/2/y", "x/2/z", "x//y", "x/1/2/y"
        )
        archive.addHistory(topics.mapIndexed { i, topic -> message(topic, "1", noon.plusSeconds(i.toLong())) })
        fun find(filter: String) = archive.rows(filter).map { it.getString("topic") }.toSet()

        for (filter in topics + listOf("#", "x/#", "ä/#", "A/#", "nothing/#")) {
            // PostgreSQL takes _ and % in a filter as its own wildcards
            if (isMonsterDB || filter.none { it in "_%\\" }) assertEquals(filter, topics.filter { TopicTree.matches(filter, it) }.toSet(), find(filter))
        }
        val others = topics.map { "$it/#" } + listOf("+", "+/+", "+/", "/+", "a/+", "+/b", "+/c", "x/+/y", "x/+/#", "+/+/y", "+/#", "x/+/+/y")
        if (isMonsterDB) {
            for (filter in others) assertEquals(filter, topics.filter { TopicTree.matches(filter, it) }.toSet(), find(filter))
        } else {
            assertEquals(setOf("a/", "a/b", "a/b/c", "a/bc", "a/\nb"), find("a/#")) // Not a itself
            assertEquals(emptySet<String>(), find("a/+")) // No wildcard +
        }
    }

    @Test
    fun selectsByTimeWithTheNewestFirst() {
        val archive = archive()
        archive.addHistory((0..9).map { message("t", "$it", noon.plusSeconds(it.toLong())) })
        fun find(from: Long?, to: Long?, limit: Int = 100) =
            archive.getHistory("t", from?.let(noon::plusSeconds), to?.let(noon::plusSeconds), limit).map { (it as JsonObject).getString("payload").toInt() }
        assertEquals((9 downTo 0).toList(), find(null, null))
        assertEquals(listOf(5, 4, 3), find(3, 5))
        assertEquals(listOf(9, 8), find(8, null))
        assertEquals(listOf(1, 0), find(null, 1))
        assertEquals(listOf(9, 8, 7), find(null, null, 3))
    }

    /** Clients use them for "no limit" */
    @Test
    fun acceptsTimesThatAreFarAway() {
        val archive = archive()
        archive.addHistory((1..3).map { message("t", "$it", noon.plusSeconds(it.toLong())) })
        val first = Instant.parse("0001-01-01T00:00:00Z")
        val last = Instant.parse("9999-12-31T23:59:59Z")
        for ((from, to) in listOf(first to null, null to last, first to last)) {
            assertEquals(3, archive.getHistory("t", from, to, 10).size())
            assertEquals(3L, archive.getArchiveStats(from, to).getJsonArray("dailyCounts").getJsonObject(0).getLong("count"))
        }
        assertEquals(0, archive.getHistory("t", last, null, 10).size())
        assertEquals(1, archive.getAggregatedHistory(listOf("t"), first, last, 60, listOf("AVG"), emptyList()).getJsonArray("rows").size())
        assertEquals(0, archive.purgeOldMessages(first).deletedCount)
    }

    @Test
    fun keepsOneMessageOfATopicWithTheSameTime() {
        val archive = archive()
        archive.addHistory(listOf(message("t", "1"), message("other", "x"), message("t", "2")))
        archive.addHistory(listOf(message("t", "3")))
        assertEquals(listOf(if (isMonsterDB) "3" else "1"), archive.payloads("t"))
        assertEquals(2, archive.rows().size)
        // Microseconds are different times
        archive.addHistory((1..5).map { message("us", "$it", noon.plusNanos(it * 1_000L)) })
        assertEquals(listOf("5", "4", "3", "2", "1"), archive.payloads("us"))
    }

    @Test(timeout = 60_000)
    fun splitsBlocksThatAreTooLargeForOneCommit() {
        val archive = archive()
        archive.addHistory((1..40).map { message("large/$it", ByteArray(1_000_000) { 'x'.code.toByte() }) }) // 40 MB
        archive.addHistory((1..30_000).map { message("small", "$it", noon.plusMillis(it.toLong())) })
        assertEquals(40, archive.rows("large/#").count { it.getString("payload").length == 1_000_000 })
        assertEquals((30_000 downTo 1).map { "$it" }, archive.payloads("small"))
    }

    @Test(timeout = 60_000)
    fun dropsOnlyTheMessageThatCannotBeStored() {
        val archive = archive()
        val tooLarge = message("large", ByteArray(17 shl 20))
        archive.addHistory(listOf(message("before", "1"), tooLarge, message("after", "1")))
        // PostgreSQL has no such limit
        assertEquals(setOf("before", "after") + if (isMonsterDB) emptySet() else setOf("large"), archive.rows().map { it.getString("topic") }.toSet())

        val topic = Base64.getEncoder().encodeToString(Random(1).nextBytes(14_000)) // 18,668 characters
        val block = listOf(message("before", "2", noon.plusSeconds(1)), message(topic, "2"), message("after", "2", noon.plusSeconds(1)))
        if (isMonsterDB) {
            archive.addHistory(block)
            assertEquals(listOf("2", "1"), archive.payloads("before"))
            assertEquals(listOf("2", "1"), archive.payloads("after"))
            val shorter = topic.take(15_000)
            archive.addHistory(listOf(message(shorter, "3")))
            assertEquals(listOf("3"), archive.payloads(shorter))
        } else {
            assertThrows(SQLException::class.java) { archive.addHistory(block) } // And nothing of the block is stored
            assertEquals(listOf("1"), archive.payloads("before"))
        }
    }

    @Test
    fun purgesByTime() {
        val archive = archive()
        archive.addHistory((0 until 1000).map { message("t/${it % 7}", "$it", noon.plusSeconds(it.toLong())) })
        assertEquals(400, archive.purgeOldMessages(noon.plusSeconds(400)).deletedCount)
        assertEquals(0, archive.purgeOldMessages(noon.plusSeconds(400)).deletedCount)
        assertEquals((400..999).map { "$it" }.toSet(), archive.payloads().toSet())
        archive.addHistory(listOf(message("old", "1")))
        assertEquals(listOf("1"), archive.payloads("old"))
        assertTrue(archive.dropStorage())
        assertFalse(runBlocking { archive.tableExists() })
    }

    @Test
    fun countsMessagesPerDay() {
        val archive = archive()
        archive.addHistory((0..9).map { message("t/$it", "1", noon.plus(it / 4L, ChronoUnit.DAYS)) })
        fun counts(from: Instant?, to: Instant?) = archive.getArchiveStats(from, to).let { stats ->
            stats.getString("minTimestamp") to stats.getJsonArray("dailyCounts").map { (it as JsonObject).getString("date") to it.getInteger("count") }
        }
        assertEquals("2026-11-10T12:00:00Z" to listOf("2026-11-10" to 4, "2026-11-11" to 4, "2026-11-12" to 2), counts(null, null))
        assertEquals("2026-11-11T12:00:00Z" to listOf("2026-11-11" to 4), counts(noon.plusSeconds(1), noon.plus(1, ChronoUnit.DAYS)))
        assertEquals(null to emptyList<Any>(), counts(noon.plus(9, ChronoUnit.DAYS), null))
    }

    @Test
    fun aggregatesWithEveryInterval() {
        val archive = archive()
        val functions = listOf("AVG", "MIN", "MAX", "COUNT")
        // Days start in UTC, but in PostgreSQL without TimescaleDB in the time zone of the broker
        val zones = if (isMonsterDB) listOf(ZoneOffset.UTC) else listOf(ZoneOffset.UTC, ZoneId.systemDefault())
        for (minutes in listOf(1, 5, 15, 60, 1440)) {
            val values = (0..39).associate { noon.plusSeconds(it * minutes * 11L) to it.toDouble() }
            archive.addHistory(values.map { (time, value) -> message("t/$minutes", "$value", time) } + message("t/$minutes", "text", noon.plusMillis(1)))
            val result = archive.getAggregatedHistory(listOf("t/$minutes", "none"), noon, noon.plus(30, ChronoUnit.DAYS), minutes, functions, emptyList())
            assertEquals(
                listOf("timestamp") + listOf("t/$minutes", "none").flatMap { topic -> functions.map { "${topic}_${it.lowercase()}" } },
                result.getJsonArray("columns").toList()
            )
            val rows = result.getJsonArray("rows").map { (it as JsonArray).toList() }
            assertTrue("$minutes minutes: $rows", zones.any { zone ->
                fun bucket(time: Instant): Instant {
                    val local = LocalDateTime.ofInstant(time, zone)
                    val minute = Duration.between(local.truncatedTo(ChronoUnit.DAYS), local).toMinutes()
                    return local.truncatedTo(ChronoUnit.DAYS).plusMinutes(minute / minutes * minutes).atZone(zone).toInstant()
                }
                rows == values.entries.groupBy({ bucket(it.key) }, { it.value }).map { (start, all) ->
                    listOf("$start", all.average(), all.min(), all.max(), all.size.toDouble(), null, null, null, 0.0)
                }
            })
        }
    }

    @Test
    fun aggregatesFieldsOfObjects() {
        val archive = archive(PayloadFormat.JSON)
        archive.addHistory(listOf("""{"v":1,"n":{"m":2.5},"s":"7","t":"x","b":true,"q'x":3,"z":null}""", """{"v":3}""", "5", "text")
            .mapIndexed { i, payload -> message("t", payload, noon.plusSeconds(i.toLong())) })
        fun average(vararg fields: String) =
            archive.getAggregatedHistory(listOf("t"), noon, noon.plusSeconds(60), 60, listOf("AVG"), fields.toList())
                .getJsonArray("rows").firstOrNull()?.let { (it as JsonArray).toList().drop(1) }
        assertEquals(listOf(2.0, 2.5, 7.0, null, null), average("v", "n.m", "s", "z", "nothing"))
        // A text or a quote in PostgreSQL makes the whole query fail
        assertEquals(if (isMonsterDB) listOf(2.0, null, null, 3.0) else null, average("v", "t", "b", "q'x"))
    }

    @Test
    fun aggregatesNumbersThatDoNotFit() {
        val archive = archive(PayloadFormat.JSON)
        archive.addHistory(listOf("""{"v":1e999,"w":-1e999,"x":1}""", """{"v":2,"w":2,"x":3}""")
            .mapIndexed { i, payload -> message("t", payload, noon.plusSeconds(i.toLong())) })
        // The driver gets the numbers as text first, and as binary data when it has used the same query a few times
        repeat(8) {
            val rows = archive.getAggregatedHistory(listOf("t"), noon, noon.plusSeconds(60), 60, listOf("MAX", "MIN"), listOf("v", "w", "x"))
                .getJsonArray("rows")
            assertEquals(
                listOf(Double.POSITIVE_INFINITY, 2.0, 2.0, Double.NEGATIVE_INFINITY, 3.0, 1.0),
                rows.firstOrNull()?.let { (it as JsonArray).toList().drop(1) }
            )
        }
    }

    @Test
    fun storesNumbersInAColumn() {
        assumeTrue(isMonsterDB)
        for (format in PayloadFormat.entries) {
            val archive = archive(format)
            val payloads = listOf("1", " -2.5e1 ", "1e999", "NaN", "+5", "007", "true", "\"1\"", "{}", "", "1".repeat(1001))
            archive.addHistory(payloads.mapIndexed { i, payload -> message("t", payload, noon.plusSeconds(i.toLong())) })
            val result = archive.executeQuery("SELECT value FROM ${archive.getName()} ORDER BY time")
            assertEquals(listOf("value", 1.0, -25.0) + payloads.drop(2).map { null }, result.map { (it as JsonArray).getValue(0) })
        }
    }

    @Test
    fun freeSqlCannotChangeAnything() {
        assumeTrue(isMonsterDB)
        val archive = archive()
        val table = archive.getName()
        archive.addHistory(listOf(message("t", "1")))
        for (sql in listOf(
            "DROP TABLE $table", "DELETE FROM $table WHERE time < now()", "INSERT INTO $table (time, topic) VALUES (now(), 'x')",
            "CREATE TABLE ${table}x (a INT)", "COMMIT; DROP TABLE $table", "ROLLBACK; DELETE FROM $table WHERE time < now()",
            "SELECT 1; DROP TABLE $table", "SELECT '\\'; DROP TABLE $table; --'", "SELECT $$;$$; DROP TABLE $table", "COMMIT", ""
        )) {
            assertTrue(sql, archive.executeQuery(sql).getValue(0).toString().startsWith("Error executing query: "))
            assertEquals(sql, listOf("1"), archive.payloads())
        }
        for (sql in listOf("SELECT COUNT(*) AS n FROM $table;", "SELECT 1 AS n -- ; no second one", "SELECT 1 AS n WHERE ';' <> '' AND /* ; */ TRUE")) {
            assertEquals(sql, """[["n"],[1]]""", archive.executeQuery(sql).toString())
        }
    }

    @Test
    fun refusesAnOrdinaryTable() {
        assumeTrue(isMonsterDB)
        val archive = open()
        waitUntil("connected") { archive.getConnectionStatus() }
        val table = archive.getName()
        sql("CREATE TABLE $table (topic TEXT, time TIMESTAMPTZ, payload_blob BYTEA, PRIMARY KEY (topic, time))")
        sql("INSERT INTO $table (topic, time) VALUES ('old', '2020-01-01T00:00:00Z')")
        try {
            assertFalse(runBlocking { archive.createTable() })
            assertFalse(runBlocking { archive.tableExists() })
            assertTrue(assertThrows(SQLException::class.java) { archive.addHistory(listOf(message("t", "1"))) }.message!!.contains("not a time series"))
            assertEquals(0, archive.purgeOldMessages(noon).deletedCount)
            assertFalse(archive.dropStorage())
            assertEquals("""[["topic"],["old"]]""", archive.executeQuery("SELECT topic FROM $table").toString())
        } finally {
            sql("DROP TABLE $table")
        }
        assertTrue(runBlocking { archive.createTable() })
        archive.addHistory(listOf(message("t", "1")))
        assertEquals(listOf("1"), archive.payloads())
    }

    /** As the brokers of a cluster */
    @Test(timeout = 60_000)
    fun severalBrokersWriteAtTheSameTime() {
        val first = archive()
        val all = listOf(first) + (1..3).map { open(name = first.getName()) }
        all.forEach { waitUntil("connected") { it.getConnectionStatus() } }
        val pool = Executors.newFixedThreadPool(all.size)
        try {
            pool.invokeAll(all.mapIndexed { broker, archive -> Callable {
                repeat(100) { block ->
                    val time = noon.plusSeconds(block.toLong())
                    archive.addHistory(listOf(message("same", "$broker", time), message("own/$broker", "$block", time)))
                }
            } }).forEach { it.get() }
        } finally {
            pool.shutdown()
        }
        assertEquals(100, first.rows("same").size)
        assertEquals(400, first.rows("own/#").size)
    }

    @Test(timeout = 90_000)
    fun startsLaterThanTheBrokerAndSurvivesAnOutage() {
        TcpLink(port).use { link ->
            link.interrupt()
            val archive = open(port = link.port)
            Thread.sleep(500)
            assertFalse(archive.getConnectionStatus())
            assertFalse(runBlocking { archive.createTable() })
            assertThrows(SQLException::class.java) { archive.addHistory(listOf(message("t", "0"))) }
            link.restore()
            waitUntil("connected") { archive.getConnectionStatus() }
            assertTrue(runBlocking { archive.createTable() })

            // The message handler repeats a block until it is stored
            var errors = 0
            for (i in 1..200) {
                if (i == 100) link.interrupt()
                val block = (1..50).map { message("t/$it", "$i", noon.plusSeconds(i.toLong())) }
                while (true) {
                    try {
                        archive.addHistory(block)
                        break
                    } catch (e: Throwable) {
                        // An assertion of the driver, which only tests enable, fails if the connection is lost in a batch
                        if (e !is SQLException && "getAutoCommit() should not throw" !in "${e.message}") throw e
                        if (isMonsterDB) assertFalse("INSERT" in e.message!!) // No SQL in the log
                        if (errors++ == 2) link.restore()
                        Thread.sleep(50)
                    }
                }
            }
            assertTrue(errors > 2)
            assertEquals(200 * 50, archive.rows().size)
        }
    }
}
