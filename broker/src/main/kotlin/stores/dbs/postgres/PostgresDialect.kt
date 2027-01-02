package at.rocworks.stores.postgres

import at.rocworks.data.BrokerMessage
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.util.logging.Logger

/**
 * What the stores of this package do differently for another database that speaks the PostgreSQL protocol.
 * The defaults are PostgreSQL itself.
 */
interface PostgresDialect {
    /** Name of the store type, the same in all enums of store types */
    val storeType: String get() = "POSTGRES"

    /** The URL of a connection with the settings that the stores need */
    fun connectionUrl(url: String): String = url

    /** Whether a store can go on with this connection. Otherwise it opens another one. */
    fun isUsable(connection: Connection): Boolean = connection.isValid(3)

    /** Whether the user store opens a lost connection again, and fails if it cannot read the users. PostgreSQL keeps the connection of the start. */
    val checksUserConnection: Boolean get() = false

    /** Whether there are DO blocks. Without them, the stores change their old tables with plain statements. */
    val hasDoBlocks: Boolean get() = true

    /** Statement for the table of the metrics if it is a time series, which is written without transactions and ON CONFLICT */
    val metricsTimeSeries: String? get() = null

    /** Why the existing table of the metrics cannot be used */
    fun metricsTableError(connection: Connection): String? = null

    /** Writes to a time series. The block can run more than once. */
    fun <T> writeTimeSeries(connection: Connection, block: () -> T): T = block()

    /** A transaction has too many changes for one commit. Nothing is stored, and a part of it can succeed. */
    fun isTooLarge(e: SQLException): Boolean = false

    /** From this size on, a single row can be too large for one commit */
    val maxRowBytes: Int get() = Int.MAX_VALUE

    /** Whether a part of a transaction can be rolled back */
    val hasSavepoints: Boolean get() = true

    /** Commits changes that must not be written twice. Returns false if they are stored, but can still get lost with one node. */
    fun commit(connection: Connection, logger: Logger): Boolean {
        connection.commit()
        return true
    }

    /** The payload as JSON, or null if it is none or cannot be stored as JSON */
    fun payloadAsJson(message: BrokerMessage): String? = message.getPayloadAsJson()

    /** Whether a message that is stored as JSON also keeps its payload as binary data, exactly as it was published */
    val keepsPayloadOfJson: Boolean get() = false

    /** Runs a transaction. The block commits it, and it can run more than once. */
    fun <T> transaction(connection: Connection, block: () -> T): T = block()

    /** Runs a transaction that only reads, or that handles conflicts itself. The block can run more than once. */
    fun <T> whenNotBusy(connection: Connection, block: () -> T): T = block()

    /**
     * Deletes the rows for a condition and commits.
     *
     * @param key column of the primary key
     * @param setParameters sets the parameters of the condition
     * @return how many rows it has deleted
     */
    fun deleteRows(connection: Connection, table: String, key: String, condition: String, setParameters: (PreparedStatement) -> Unit): Int {
        val count = connection.prepareStatement("DELETE FROM $table WHERE $condition").use {
            setParameters(it)
            it.executeUpdate()
        }
        connection.commit()
        return count
    }

    /**
     * Stores messages, in order.
     *
     * @param asJson whether the store wants payloads as JSON if possible
     * @param insert writes and commits the given messages, with payloads as JSON or only as binary data. It can be
     *   called more than once, also again for the same messages.
     */
    fun writeMessages(
        connection: Connection, messages: List<BrokerMessage>, asJson: Boolean, logger: Logger,
        insert: (messages: List<BrokerMessage>, asJson: Boolean) -> Unit
    ) = insert(messages, asJson)

    object PostgreSQL : PostgresDialect
}
