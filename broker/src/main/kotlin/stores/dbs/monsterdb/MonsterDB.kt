package at.rocworks.stores.monsterdb

import at.rocworks.data.BrokerMessage
import at.rocworks.stores.postgres.PostgresDialect
import io.vertx.core.json.JsonObject
import org.postgresql.core.BaseConnection
import org.postgresql.core.TransactionState
import java.sql.BatchUpdateException
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.sql.Timestamp
import java.time.Instant
import java.util.logging.Logger

/**
 * MonsterDB speaks the PostgreSQL protocol, so its stores are the PostgreSQL classes with this dialect.
 * Only an archive has a class of its own, because it is a time series with other columns and queries.
 */
object MonsterDB : PostgresDialect {
    private const val CONFLICT = "40001" // Another client was faster, nothing is stored
    private const val BUSY = "53300" // Too many statements at once, or writes are paused, for example without the second node. Nothing is stored
    private const val COMMIT_UNKNOWN = "57P03" // Stored on this node, but not confirmed by the second one
    private val NOTHING_STORED = setOf(CONFLICT, BUSY)
    private val TEMPORARY = NOTHING_STORED + COMMIT_UNKNOWN
    private const val TOO_LARGE = "54000"
    private const val TRANSACTION_ABORTED = "25P02"
    private const val WRITABLE = "targetServerType=primary"
    private const val MAX_ATTEMPTS = 10

    // A time is the number of nanoseconds since 1970 in 64 bits, and the driver sends microseconds
    private val MIN_TIME = Instant.parse("1677-09-21T00:12:43.145225Z")
    private val MAX_TIME = Instant.parse("2262-04-11T23:47:16.854775Z")

    private const val MAX_JSON_BYTES = 1 shl 20

    // One commit holds 16 MiB and 100,000 rows
    private const val MAX_BYTES = 8 shl 20
    private const val MAX_ROWS = 20_000
    private const val ROW_BYTES = 200

    override val maxRowBytes = MAX_BYTES

    private const val MAX_DELETED_ROWS = 20_000

    const val SCHEMA_ERROR = "MonsterDB has no schemas. Remove the schema, and use a database of its own to separate the tables"

    override val storeType = "MONSTERDB"

    /** JSONB changes numbers and the order of fields, and the last value store reads only the binary data */
    override val keepsPayloadOfJson = true

    override val checksUserConnection = true

    override val hasDoBlocks = false

    override val hasSavepoints = false

    override val metricsTimeSeries = """
        CREATE TIMESERIES TABLE IF NOT EXISTS metrics (
            "timestamp" TIMESTAMPTZ NOT NULL,
            metric_type TEXT NOT NULL,
            identifier TEXT NOT NULL,
            metrics JSONB NOT NULL
        ) TIME "timestamp" TAGS (metric_type, identifier)
    """.trimIndent()

    override fun metricsTableError(connection: Connection): String? =
        if (isTimeSeries(connection, "metrics") == true) null
        else "The table metrics exists, but it is not a time series. It can be from the store type POSTGRES. Drop it to store metrics"

    /** Url, user and password of the section MonsterDB */
    class Access(val url: String, val user: String, val password: String)

    /** Throws an exception if the section MonsterDB cannot be used */
    fun access(config: JsonObject): Access {
        val section = config.getJsonObject("MonsterDB")
        configError(section)?.let { throw IllegalArgumentException(it) }
        return Access(section.getString("Url"), section.getString("User", ""), section.getString("Pass", ""))
    }

    /** Why this configuration cannot be used, or null if it can */
    fun configError(section: JsonObject?): String? = when {
        section?.getString("Url").isNullOrBlank() -> "MonsterDB configuration (Url) not found or empty"
        !section.getString("Schema").isNullOrBlank() -> SCHEMA_ERROR
        else -> null
    }

    /**
     * The stores ignore how many rows a statement has changed, so it is no conflict if another client was faster.
     * With several nodes in the URL, the connection goes to the one that accepts writes.
     * Without the error details, the message of an exception does not contain the complete SQL with all its values.
     */
    override fun connectionUrl(url: String): String {
        if (!url.startsWith("jdbc:postgresql:")) return url
        val counts = "-c%20monsterdb.conflict_counts=lower"
        var result = url
        fun add(parameter: String) { result += (if ('?' in result) "&" else "?") + parameter }
        if ("monsterdb.conflict_counts" !in url) {
            val options = Regex("[?&]options=[^&]+")
            if (options in url) result = url.replace(options, "$0%20$counts") else add("options=$counts")
        }
        if ("logServerErrorDetail=" !in url) add("logServerErrorDetail=false")
        if ("targetServerType=" !in url) add(WRITABLE)
        return result
    }

    /** After a planned switch of two nodes, connections to the old node stay open, but it rejects every write */
    override fun isUsable(connection: Connection): Boolean {
        if (!connection.isValid(3)) return false
        if (WRITABLE !in connection.metaData.url) return true
        val isReadOnly = try { // Does not begin a transaction, unlike a statement of this connection
            synchronized(connection) { // An error would end the transaction of another thread
                connection.unwrap(BaseConnection::class.java).execSQLQuery("SHOW transaction_read_only").use { it.next() && it.getString(1) == "on" }
            }
        } catch (e: SQLException) {
            return e.sqlState == TRANSACTION_ABORTED || e.sqlState == BUSY
        }
        if (isReadOnly) connection.close()
        return !isReadOnly
    }

    /** For a store that only reads. It can also use a passive node and an account without permission to write. */
    fun readOnlyUrl(url: String) = if ("targetServerType=" in url) url else "$url${if ('?' in url) "&" else "?"}targetServerType=any"

    override fun isTooLarge(e: SQLException) = e.sqlState == TOO_LARGE

    /**
     * If the second node does not answer, the commit fails, but its changes are stored. Only a commit can say that: an
     * insert can fail with the same error if it needs new numbers for an identity column, and then nothing is stored.
     */
    override fun commit(connection: Connection, logger: Logger): Boolean {
        try {
            connection.commit()
            return true
        } catch (e: SQLException) {
            if (e.sqlState != COMMIT_UNKNOWN || e.message?.contains("locally committed") != true) throw e
            logger.warning("The changes are stored, but only on one node of the database: ${e.message}")
            return false
        }
    }

    /** For a condition. MonsterDB stores no other times and rejects them, but clients use them for "no limit". */
    fun queryTime(time: Instant): Timestamp = Timestamp.from(time.coerceIn(MIN_TIME, MAX_TIME))

    /** SQLSTATE and message of the server */
    fun errorText(e: SQLException): String {
        val cause = if (e is BatchUpdateException) e.nextException ?: e else e
        return "[${e.sqlState}] ${cause.message}"
    }

    override fun payloadAsJson(message: BrokerMessage): String? =
        if (message.payload.size > MAX_JSON_BYTES) null else message.getPayloadAsJson()?.takeIf { "\\u0000" !in it }

    override fun <T> transaction(connection: Connection, block: () -> T): T = repeat(connection, NOTHING_STORED, block)

    override fun <T> whenNotBusy(connection: Connection, block: () -> T): T = repeat(connection, setOf(BUSY), block)

    /** The rows can be written again even if they may be stored already */
    override fun <T> writeTimeSeries(connection: Connection, block: () -> T): T = repeat(connection, TEMPORARY, block)

    /** Synchronized, so that the rollback does not remove the changes of another thread with the same connection */
    private fun <T> repeat(connection: Connection, temporary: Set<String>, block: () -> T): T {
        var attempt = 1
        while (true) {
            synchronized(connection) {
                try {
                    begin(connection)
                    return block()
                } catch (e: SQLException) {
                    rollback(connection)
                    if (e.sqlState !in temporary || attempt == MAX_ATTEMPTS) throw e
                }
            }
            pause(attempt++)
        }
    }

    /**
     * The driver sends BEGIN together with the first statement and does not wait for the answer. If MonsterDB refused
     * only BEGIN, it would store the changes of this statement at once, and the repetition would store them again.
     */
    private fun begin(connection: Connection) {
        if (connection.autoCommit) return
        val driver = connection.unwrap(BaseConnection::class.java)
        if (driver.transactionState == TransactionState.IDLE) driver.execSQLUpdate("BEGIN")
    }

    /** 10, 20, 40 ms and so on, together 5 seconds */
    private fun pause(attempt: Int) = Thread.sleep(5L shl attempt)

    /**
     * A rollback can fail like every other statement. The transaction must not stay open then, because the next commit
     * would also store its changes. Without the connection it ends too, and the health check opens another one.
     */
    private fun rollback(connection: Connection) {
        if (connection.isClosed || connection.autoCommit) return
        for (attempt in 1..MAX_ATTEMPTS) {
            try {
                return connection.rollback()
            } catch (e: SQLException) {
                if (e.sqlState != BUSY || attempt == MAX_ATTEMPTS) break
                pause(attempt)
            }
        }
        connection.close()
    }

    /** In parts if there are too many rows for one commit */
    override fun deleteRows(connection: Connection, table: String, key: String, condition: String, setParameters: (PreparedStatement) -> Unit): Int {
        fun delete(condition: String) = transaction(connection) { super.deleteRows(connection, table, key, condition, setParameters) }
        try {
            return delete(condition)
        } catch (e: SQLException) {
            if (e.sqlState != TOO_LARGE) throw e
        }
        return generateSequence { delete("$key IN (SELECT $key FROM $table WHERE $condition LIMIT $MAX_DELETED_ROWS)").takeIf { it > 0 } }.sum()
    }

    override fun writeMessages(
        connection: Connection, messages: List<BrokerMessage>, asJson: Boolean, logger: Logger,
        insert: (messages: List<BrokerMessage>, asJson: Boolean) -> Unit
    ) = writeInParts(connection, messages, asJson, logger, NOTHING_STORED, insert)

    /** Like [writeMessages] for a time series. Its rows can be written again even if they may be stored already. */
    fun writeSeries(
        connection: Connection, messages: List<BrokerMessage>, asJson: Boolean, logger: Logger,
        insert: (messages: List<BrokerMessage>, asJson: Boolean) -> Unit
    ) = writeInParts(connection, messages, asJson, logger, TEMPORARY, insert)

    private fun writeInParts(
        connection: Connection, messages: List<BrokerMessage>, asJson: Boolean, logger: Logger, temporary: Set<String>,
        insert: (List<BrokerMessage>, Boolean) -> Unit
    ) {
        fun write(part: List<BrokerMessage>, asJson: Boolean) {
            try {
                repeat(connection, temporary) { insert(part, asJson) }
            } catch (e: SQLException) {
                // Only for errors that a message causes: it is too large, or class 22, invalid data
                if (e.sqlState != TOO_LARGE && e.sqlState?.startsWith("22") != true) throw e
                when {
                    part.size > 1 -> part.chunked((part.size + 1) / 2).forEach { write(it, asJson) }
                    asJson -> write(part, false) // JSON has more limits than binary data
                    else -> part.forEach {
                        logger.warning("Message for topic [${it.topicName.take(200)}] with ${it.payload.size} bytes is not stored: ${errorText(e)}")
                    }
                }
            }
        }

        var start = 0
        var bytes = 0L
        messages.forEachIndexed { i, message ->
            val size = ROW_BYTES + message.topicName.length + message.payload.size
            if (i > start && (bytes + size > MAX_BYTES || i - start == MAX_ROWS)) {
                write(messages.subList(start, i), asJson)
                start = i
                bytes = 0
            }
            bytes += size
        }
        if (start < messages.size) write(messages.subList(start, messages.size), asJson)
    }

    /** Null if the table does not exist. CREATE TIMESERIES TABLE IF NOT EXISTS also accepts an ordinary table. */
    fun isTimeSeries(connection: Connection, table: String): Boolean? =
        connection.prepareStatement("SELECT indexname FROM pg_indexes WHERE tablename = ?").use { statement ->
            statement.setString(1, table)
            val result = statement.executeQuery()
            val indexes = generateSequence { if (result.next()) result.getString(1) else null }.toSet()
            if (indexes.isEmpty()) null else "${table}_pkey" !in indexes
        }

    /**
     * SQL condition for an MQTT topic filter, with its parameters. LIKE finds the series through the index, but _ and %
     * in the filter match too much, and a pattern with an escape character would not use the index. The regular
     * expression then selects the right ones.
     */
    fun topicCondition(filter: String): Pair<String, List<String>> {
        if (filter == "#") return "TRUE" to emptyList()
        if ('+' !in filter && '#' !in filter) return "topic = ?" to listOf(filter)

        val withParent = filter.endsWith("/#") // a/# also matches a
        val levels = filter.removeSuffix("/#")
        val pattern = levels.map { if (it == '+' || it == '#') '%' else if (it == '\\') '_' else it }.joinToString("")
        val regex = levels.map {
            when (it) {
                '+' -> "[^/]*"
                '#' -> ".*"
                in "\\.*?()|[]{}^$" -> "\\$it"
                else -> "$it"
            }
        }.joinToString("")
        return "topic LIKE ? AND topic ~ ?" to
            listOf(if (withParent) "$pattern%" else pattern, "(?s)^$regex${if (withParent) "(/.*)?" else ""}$")
    }
}
