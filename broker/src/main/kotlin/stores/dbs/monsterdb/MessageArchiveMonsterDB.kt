package at.rocworks.stores.monsterdb

import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.data.PurgeResult
import at.rocworks.stores.IMessageArchiveExtended
import at.rocworks.stores.MessageArchiveType
import at.rocworks.stores.PayloadFormat
import at.rocworks.stores.postgres.MessageArchivePostgres
import at.rocworks.stores.postgres.PostgresConnection
import io.vertx.core.AbstractVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.postgresql.core.BaseConnection
import org.postgresql.core.Parser
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.SQLException
import java.sql.Timestamp
import java.sql.Types
import java.time.Instant
import java.time.ZoneOffset

/**
 * Archive as a time series. MonsterDB writes time series only outside of transactions, and always without ON CONFLICT:
 * of two messages with the same topic and microsecond, it keeps the last one.
 */
class MessageArchiveMonsterDB(
    private val name: String,
    url: String,
    private val username: String,
    private val password: String,
    private val payloadFormat: PayloadFormat = PayloadFormat.DEFAULT
) : AbstractVerticle(), IMessageArchiveExtended {
    private val logger = Utils.getLogger(this::class.java, name)
    private val tableName = name.lowercase()
    private val url = MonsterDB.connectionUrl(url)

    @Volatile
    private var isChecked = false

    private val db = object : PostgresConnection(logger, this.url, username, password, MonsterDB) {
        override fun init(connection: Connection): Future<Void> {
            isChecked = false
            return Future.succeededFuture()
        }
    }

    override fun getName(): String = name
    override fun getType() = MessageArchiveType.MONSTERDB

    override fun getConnectionStatus(): Boolean = db.getConnectionStatus()

    override fun start(startPromise: Promise<Void>) {
        db.start(vertx, startPromise)
    }

    override fun stopStore(): Future<Void> = db.stop()

    override fun stop(stopPromise: Promise<Void>) {
        db.stop().onComplete { stopPromise.complete() }
    }

    override suspend fun createTable(): Boolean {
        return try {
            val connection = db.connection ?: return false
            connection.createStatement().use {
                it.executeUpdate(
                    """
                    CREATE TIMESERIES TABLE IF NOT EXISTS $tableName (
                        time TIMESTAMPTZ NOT NULL,
                        topic TEXT NOT NULL,
                        value DOUBLE PRECISION,
                        payload_blob BYTEA,
                        payload_json JSONB,
                        qos INT,
                        retained BOOLEAN,
                        client_id TEXT,
                        message_uuid TEXT
                    ) TIME time TAGS (topic)
                    """.trimIndent()
                )
            }
            checkTable(connection)
            true
        } catch (e: SQLException) {
            logger.severe("Error creating table [$tableName]: ${MonsterDB.errorText(e)}")
            false
        }
    }

    override suspend fun tableExists(): Boolean {
        return try {
            db.connection?.let { MonsterDB.isTimeSeries(it, tableName) } == true
        } catch (e: SQLException) {
            logger.warning("Error checking if table [$tableName] exists: ${MonsterDB.errorText(e)}")
            false
        }
    }

    /** An ordinary table would keep all its keys in memory. It can be the archive of a group that had the type POSTGRES. */
    private fun checkTable(connection: Connection) {
        if (isChecked) return
        when (MonsterDB.isTimeSeries(connection, tableName)) {
            true -> isChecked = true
            false -> throw SQLException(
                "The table exists, but it is not a time series. Drop it, then the archive starts within 5 minutes, " +
                        "or use an archive group with another name", "42809")
            null -> {} // The next statement reports it
        }
    }

    override fun addHistory(messages: List<BrokerMessage>) {
        val sql = "INSERT INTO $tableName (time, topic, value, payload_blob, payload_json, qos, retained, client_id, message_uuid) " +
                "VALUES (?, ?, ?, ?, ?::JSONB, ?, ?, ?, ?)"
        try {
            val connection = db.connection ?: throw SQLException("Database connection not available")
            checkTable(connection)
            connection.prepareStatement(sql).use { statement ->
                MonsterDB.writeSeries(connection, messages, payloadFormat == PayloadFormat.JSON, logger) { part, asJson ->
                    statement.clearBatch()
                    for (message in part) {
                        val json = if (asJson) MonsterDB.payloadAsJson(message) else null
                        val value = numberOf(message.payload)
                        statement.setTimestamp(1, Timestamp.from(message.time))
                        statement.setString(2, message.topicName)
                        if (value != null) statement.setDouble(3, value) else statement.setNull(3, Types.DOUBLE)
                        statement.setBytes(4, if (json == null) message.payload else null)
                        statement.setString(5, json)
                        statement.setInt(6, message.qosLevel)
                        statement.setBoolean(7, message.isRetain)
                        statement.setString(8, message.clientId)
                        statement.setString(9, message.messageUuid)
                        statement.addBatch()
                    }
                    statement.executeBatch()
                }
            }
        } catch (e: SQLException) {
            // Without the original exception, because it contains the complete SQL
            throw SQLException("Table [$tableName]: ${MonsterDB.errorText(e)}", e.sqlState)
        }
    }

    override fun getHistory(topic: String, startTime: Instant?, endTime: Instant?, limit: Int): JsonArray {
        val (condition, parameters) = MonsterDB.topicCondition(topic)
        val sql = "SELECT topic, time, payload_blob, payload_json, qos, client_id FROM $tableName " +
                "WHERE $condition${timeCondition(startTime, endTime)} ORDER BY time DESC LIMIT ?"
        val messages = JsonArray()
        query(sql, "history") { statement ->
            var index = 1
            parameters.forEach { statement.setString(index++, it) }
            listOfNotNull(startTime, endTime).forEach { statement.setTimestamp(index++, MonsterDB.queryTime(it)) }
            statement.setInt(index, limit)
            val result = statement.executeQuery()
            while (result.next()) messages.add(MessageArchivePostgres.historyRow(result, topic))
        }
        return messages
    }

    private fun timeCondition(startTime: Instant?, endTime: Instant?) =
        (if (startTime != null) " AND time >= ?" else "") + (if (endTime != null) " AND time <= ?" else "")

    private fun query(sql: String, what: String, block: (PreparedStatement) -> Unit) {
        try {
            val connection = db.connection ?: return logger.warning("No database connection for the $what")
            connection.prepareStatement(sql).use { statement -> MonsterDB.whenNotBusy(connection) { block(statement) } }
        } catch (e: SQLException) {
            logger.severe("Error reading the $what: ${MonsterDB.errorText(e)}")
        }
    }

    /**
     * One statement in a transaction that cannot change anything, because the SQL can come from an AI client.
     * It does not use the connection that writes the messages.
     */
    override fun executeQuery(sql: String): JsonArray {
        return try {
            DriverManager.getConnection(url, username, password).use { connection ->
                // A second statement could end the transaction. The driver splits the SQL with the same parser.
                val standardStrings = connection.unwrap(BaseConnection::class.java).standardConformingStrings
                if (Parser.parseJdbcSql(sql, standardStrings, false, true, false, false).size > 1) {
                    throw SQLException("Only one statement is allowed", "42601")
                }
                connection.isReadOnly = true
                connection.autoCommit = false
                connection.createStatement().use { MessageArchivePostgres.queryResult(it.executeQuery(sql)) }
            }
        } catch (e: SQLException) {
            logger.severe("Error executing query: ${MonsterDB.errorText(e)}")
            JsonArray().add("Error executing query: ${e.message}")
        }
    }

    override fun getAggregatedHistory(
        topics: List<String>,
        startTime: Instant,
        endTime: Instant,
        intervalMinutes: Int,
        functions: List<String>,
        fields: List<String>
    ): JsonObject {
        val columns = JsonArray().add("timestamp")
        val rows = JsonArray()
        val expressions = mutableListOf<String>()
        val parameters = mutableListOf<String>()
        for (topic in topics) for (field in fields.ifEmpty { listOf("") }) for (function in functions) {
            require(function.matches(Regex("\\w+"))) { "Invalid aggregation function [$function]" }
            columns.add(MessageArchivePostgres.aggregationColumn(topic, field, function))
            expressions.add("${function.uppercase()}(CASE WHEN topic = ? THEN ${numberExpression(field)} END) AS c${expressions.size}")
            parameters.add(topic)
        }
        if (expressions.isNotEmpty()) {
            val sql = "SELECT time_bucket('$intervalMinutes minutes', time) AS bucket, ${expressions.joinToString(", ")} FROM $tableName " +
                    "WHERE topic IN (${topics.joinToString(", ") { "?" }})${timeCondition(startTime, endTime)} GROUP BY bucket ORDER BY bucket"
            query(sql, "aggregated history") { statement ->
                var index = 1
                (parameters + topics).forEach { statement.setString(index++, it) }
                statement.setTimestamp(index++, MonsterDB.queryTime(startTime))
                statement.setTimestamp(index, MonsterDB.queryTime(endTime))
                val result = statement.executeQuery()
                while (result.next()) {
                    val row = JsonArray().add(result.getTimestamp(1).toInstant().toString())
                    for (i in expressions.indices) row.add(result.getString(i + 2)?.let { numberFromText(it) })
                    rows.add(row)
                }
            }
        }
        return JsonObject().put("columns", columns).put("rows", rows)
    }

    /** The payload or a field of a JSON object as a number, else NULL. A field can be nested: a.b */
    private fun numberExpression(field: String): String {
        if (field.isEmpty()) return "value"
        val path = field.split(".").map { "'${it.replace("'", "''")}'" }
        val text = (listOf("payload_json") + path.dropLast(1)).joinToString("->") + "->>" + path.last()
        return "CASE WHEN $text ~ '$NUMBER' THEN ($text)::DOUBLE PRECISION END"
    }

    /** With days in UTC */
    override fun getArchiveStats(startTime: Instant?, endTime: Instant?): JsonObject {
        var minTimestamp: String? = null
        val dailyCounts = JsonArray()
        fun setTimes(statement: PreparedStatement) = listOfNotNull(startTime, endTime).forEachIndexed { i, time ->
            statement.setTimestamp(i + 1, MonsterDB.queryTime(time))
        }
        val from = "FROM $tableName WHERE TRUE${timeCondition(startTime, endTime)}"
        query("SELECT time $from ORDER BY time LIMIT 1", "archive statistics") { statement -> // Much faster than MIN
            setTimes(statement)
            val result = statement.executeQuery()
            if (result.next()) minTimestamp = result.getTimestamp(1).toInstant().toString()
        }
        query("SELECT date_trunc('day', time) AS day, COUNT(*) $from GROUP BY day ORDER BY day", "archive statistics") { statement ->
            setTimes(statement)
            val result = statement.executeQuery()
            while (result.next()) dailyCounts.add(JsonObject()
                .put("date", result.getTimestamp(1).toInstant().atOffset(ZoneOffset.UTC).toLocalDate().toString())
                .put("count", result.getLong(2)))
        }
        return JsonObject().put("minTimestamp", minTimestamp).put("dailyCounts", dailyCounts)
    }

    override fun purgeOldMessages(olderThan: Instant): PurgeResult {
        val startTime = System.currentTimeMillis()
        var deletedCount = 0
        try {
            db.connection?.let { connection ->
                checkTable(connection)
                connection.prepareStatement("DELETE FROM $tableName WHERE time < ?").use { statement ->
                    statement.setTimestamp(1, MonsterDB.queryTime(olderThan))
                    deletedCount = MonsterDB.transaction(connection) { statement.executeUpdate() }
                }
            }
        } catch (e: SQLException) {
            logger.severe("Error purging old messages from [$name]: ${MonsterDB.errorText(e)}")
        }
        return PurgeResult(deletedCount, System.currentTimeMillis() - startTime)
    }

    override fun dropStorage(): Boolean {
        return try {
            db.connection?.let { connection ->
                checkTable(connection)
                connection.createStatement().use { it.executeUpdate("DROP TABLE IF EXISTS $tableName") }
                true
            } ?: false
        } catch (e: SQLException) {
            logger.severe("Error dropping table [$tableName]: ${MonsterDB.errorText(e)}")
            false
        }
    }

    companion object {
        private const val NUMBER = "^[ \\t\\n\\r]*-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?[ \\t\\n\\r]*$"
        private const val MAX_NUMBER_BYTES = 1000
        private val numberRegex = Regex(NUMBER)

        /** The payload if it is a plain JSON number that fits. MonsterDB does not accept infinity. */
        internal fun numberOf(payload: ByteArray): Double? {
            if (payload.isEmpty() || payload.size > MAX_NUMBER_BYTES) return null
            val text = String(payload, Charsets.ISO_8859_1)
            return if (numberRegex.matches(text)) text.trim().toDouble().takeIf { it.isFinite() } else null
        }

        /** MonsterDB sends infinity as inf, which the driver cannot read as a number */
        private fun numberFromText(text: String): Double = when (text) {
            "inf" -> Double.POSITIVE_INFINITY
            "-inf" -> Double.NEGATIVE_INFINITY
            else -> text.toDouble()
        }
    }
}
