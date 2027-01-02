package at.rocworks.stores.postgres

import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.stores.DeliveryState
import at.rocworks.stores.IQueueStoreSync
import at.rocworks.stores.QueueStoreType
import io.vertx.core.AbstractVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import java.sql.*

/**
 * PGMQ-inspired single-table queue store with visibility timeout.
 *
 * Key differences from V1:
 * - Single table (no separate client mapping table)
 * - Payload duplicated per subscriber (no JOINs)
 * - Visibility timeout (vt) replaces integer status column
 * - ACK = DELETE (no mark-delivered + purge cycle)
 * - msg_id BIGINT IDENTITY for FIFO ordering (no UUID sorting)
 */
class QueueStorePostgres(
    private val url: String,
    private val username: String,
    private val password: String,
    private val schema: String? = null,
    private val visibilityTimeoutSeconds: Int = 30,
    private val dialect: PostgresDialect = PostgresDialect.PostgreSQL
): AbstractVerticle(), IQueueStoreSync {
    private val logger = Utils.getLogger(this::class.java)

    private val tableName = "messagequeue"

    companion object {
        // Payload of the messages locked in one write; the last one can exceed it
        private const val MAX_FETCH_BYTES = 8L shl 20
        // Messages of one client in one statement; fewer are written one by one
        private const val MIN_GROUP = 10
        private const val MAX_GROUP = 1000
        // SQLSTATE classes of data that the database does not accept: data exception, integrity constraint violation
        private const val DATA_EXCEPTION = "22"
        private val INVALID_DATA = setOf(DATA_EXCEPTION, "23")
        // Shorter client ids always fit in the indexes
        private const val LONG_CLIENT_ID = 2000
    }


    override fun getType(): QueueStoreType = QueueStoreType.valueOf(dialect.storeType)

    private val db = object : PostgresConnection(logger, url, username, password, dialect) {
        override fun init(connection: Connection): Future<Void> {
            val promise = Promise.promise<Void>()
            try {
                connection.autoCommit = false

                if (!schema.isNullOrBlank()) {
                    connection.createStatement().use { stmt ->
                        stmt.execute("CREATE SCHEMA IF NOT EXISTS \"$schema\"")
                        stmt.execute("SET search_path TO \"$schema\", public")
                    }
                }

                connection.createStatement().use { statement ->
                    statement.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS $tableName (
                            msg_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                            message_uuid VARCHAR(36) NOT NULL,
                            client_id VARCHAR(65535) NOT NULL,
                            topic TEXT NOT NULL,
                            payload BYTEA,
                            qos INT NOT NULL,
                            retained BOOLEAN NOT NULL DEFAULT FALSE,
                            publisher_id VARCHAR(65535),
                            creation_time BIGINT NOT NULL,
                            message_expiry_interval BIGINT,
                            vt TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
                            read_ct INT NOT NULL DEFAULT 0,
                            response_topic TEXT,
                            correlation_data BYTEA,
                            content_type TEXT,
                            payload_format_indicator INT,
                            user_properties TEXT,
                            packet_id INT,
                            stage INT NOT NULL DEFAULT 0
                        )
                    """.trimIndent())

                    statement.executeUpdate(
                        "CREATE INDEX IF NOT EXISTS ${tableName}_fetch_idx ON $tableName (client_id, vt ASC)"
                    )
                    statement.executeUpdate(
                        "CREATE INDEX IF NOT EXISTS ${tableName}_client_uuid_idx ON $tableName (client_id, message_uuid)"
                    )

                    statement.executeUpdate("ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS response_topic TEXT")
                    statement.executeUpdate("ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS correlation_data BYTEA")
                    statement.executeUpdate("ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS content_type TEXT")
                    statement.executeUpdate("ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS payload_format_indicator INT")
                    statement.executeUpdate("ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS user_properties TEXT")
                    // Outbound delivery state (packet id, stage)
                    statement.executeUpdate("ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS packet_id INT")
                    statement.executeUpdate("ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS stage INT NOT NULL DEFAULT 0")
                }

                connection.commit()
                logger.fine("Queue table '$tableName' is ready [${Utils.getCurrentFunctionName()}]")
                promise.complete()
            } catch (e: Exception) {
                logger.severe("Error creating queue table: ${e.message} [${Utils.getCurrentFunctionName()}]")
                promise.fail(e)
            }
            return promise.future()
        }
    }

    override fun start(startPromise: Promise<Void>) {
        db.start(vertx, startPromise)
    }

    // -------------------------------------------------------------------------
    // Enqueue: one row per (message, client) — payload duplicated per subscriber
    // -------------------------------------------------------------------------

    override fun enqueueMessages(messages: List<Pair<BrokerMessage, List<String>>>) {
        try {
            val connection = db.connection ?: throw SQLException("No connection")
            val rows = messages.flatMap { (message, clientIds) -> clientIds.map { Pair(message, it) } }
            if (!dialect.hasSavepoints) insertInParts(connection, rows)
            else try {
                insertRows(connection, rows)
            } catch (e: SQLException) {
                if (!isInvalidData(e, rows)) throw e
                // It would fail forever, and all later messages would wait
                connection.rollback()
                insertValidRows(connection, rows, HashSet())
            }
            connection.commit()
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            logger.warning("Error enqueuing messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
            throw RuntimeException(e)
        }
    }

    /** The program limit is also reported for temporary reasons, e.g. when the database needs a VACUUM. */
    private fun isInvalidData(e: SQLException, rows: List<Pair<BrokerMessage, String>>) = e.sqlState?.take(2) in INVALID_DATA ||
        e.sqlState == WRITE_TOO_LARGE && rows.any { it.second.length > LONG_CLIENT_ID }

    /** Halves the rows until only those are left out that the database does not accept. */
    private fun insertValidRows(connection: Connection, rows: List<Pair<BrokerMessage, String>>, invalidClientIds: MutableSet<String>) {
        val remaining = if (invalidClientIds.isEmpty()) rows else rows.filter { it.second !in invalidClientIds }
        if (remaining.isEmpty()) return
        val savepoint = connection.setSavepoint()
        try {
            insertRows(connection, remaining)
            connection.releaseSavepoint(savepoint)
        } catch (e: SQLException) {
            if (!isInvalidData(e, remaining)) throw e
            connection.rollback(savepoint)
            if (remaining.size > 1) {
                remaining.chunked((remaining.size + 1) / 2).forEach { insertValidRows(connection, it, invalidClientIds) }
                return
            }
            val (message, clientId) = remaining[0]
            logger.severe("The database does not accept a message for [${message.topicName}], it will be LOST for client [${clientId.take(100)}]: ${e.message}")
            if (e.sqlState == WRITE_TOO_LARGE) invalidClientIds.add(clientId)
        }
    }

    // Rows of a batch that is not complete, for insertInParts: message uuid and client id, and the connection that has stored them
    private val storedRows = HashSet<Pair<String, String>>()
    private var storedBy: Connection? = null
    private var isConfirmed = true // Whether a second node has them too, if the database needs one

    /**
     * Without savepoints every part is a transaction of its own. The caller repeats the whole batch after an error, and
     * the rows that are stored already are left out then.
     */
    private fun insertInParts(connection: Connection, rows: List<Pair<BrokerMessage, String>>) {
        if (storedBy !== connection) { // It can be another node, and the rows can be missing there
            storedRows.clear()
            isConfirmed = true
            storedBy = connection
        }
        insertPart(connection, if (storedRows.isEmpty()) rows else rows.filter { (message, clientId) -> Pair(message.messageUuid, clientId) !in storedRows })
        if (!isConfirmed) confirmRows(connection)
        storedRows.clear()
    }

    /** Halves the rows if they are too many for one commit, or to find those that the database does not accept. */
    private fun insertPart(connection: Connection, rows: List<Pair<BrokerMessage, String>>) {
        if (rows.isEmpty()) return
        try {
            dialect.transaction(connection) {
                insertRows(connection, rows)
                isConfirmed = dialect.commit(connection, logger)
            }
            rows.mapTo(storedRows) { (message, clientId) -> Pair(message.messageUuid, clientId) }
        } catch (e: SQLException) {
            val isTooLarge = dialect.isTooLarge(e)
            // No rule of the table depends on the data, so other than in PostgreSQL class 23 is not a reason to lose a message
            if (!isTooLarge && e.sqlState?.startsWith(DATA_EXCEPTION) != true) throw e
            if (rows.size > 1) return rows.chunked((rows.size + 1) / 2).forEach { insertPart(connection, it) }
            val (message, clientId) = rows[0]
            if (isTooLarge && rowSize(message, clientId) < dialect.maxRowBytes) throw e
            logger.severe("The database does not accept a message for [${message.topicName.take(200)}] with ${message.payload.size} bytes, it will be LOST for client [${clientId.take(100)}]: ${e.message}")
        }
    }

    private fun rowSize(message: BrokerMessage, clientId: String): Int {
        val texts = listOfNotNull(
            message.topicName, clientId, message.clientId, message.responseTopic, message.contentType,
            message.userProperties?.let { BrokerMessage.userPropertiesToJson(it) }
        )
        return message.payload.size + (message.correlationData?.size ?: 0) + texts.sumOf { it.toByteArray().size }
    }

    /** The next commit succeeds only if both nodes have everything before it, so this change without an effect is enough. */
    private fun confirmRows(connection: Connection) {
        dialect.transaction(connection) {
            connection.prepareStatement("UPDATE $tableName SET read_ct = read_ct WHERE msg_id = (SELECT MAX(msg_id) FROM $tableName)").use { it.executeUpdate() }
            if (!dialect.commit(connection, logger)) throw SQLException("The second node of the database has not confirmed the messages")
        }
        isConfirmed = true
    }

    private fun insertRows(connection: Connection, rows: List<Pair<BrokerMessage, String>>) {
        val sql = """
            INSERT INTO $tableName
                (message_uuid, client_id, topic, payload, qos, retained, publisher_id,
                 creation_time, message_expiry_interval, response_topic, correlation_data,
                 content_type, payload_format_indicator, user_properties)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """.trimIndent()
        connection.prepareStatement(sql).use { ps ->
            rows.forEach { (message, clientId) ->
                ps.setString(1, message.messageUuid)
                ps.setString(2, clientId)
                ps.setString(3, message.topicName)
                ps.setBytes(4, message.payload)
                ps.setInt(5, message.qosLevel)
                ps.setBoolean(6, message.isRetain)
                ps.setString(7, message.clientId)
                ps.setLong(8, message.time.toEpochMilli())
                if (message.messageExpiryInterval != null) {
                    ps.setLong(9, message.messageExpiryInterval)
                } else {
                    ps.setNull(9, Types.BIGINT)
                }
                ps.setString(10, message.responseTopic)
                ps.setBytes(11, message.correlationData)
                ps.setString(12, message.contentType)
                if (message.payloadFormatIndicator != null) {
                    ps.setInt(13, message.payloadFormatIndicator)
                } else {
                    ps.setNull(13, Types.INTEGER)
                }
                if (message.userProperties != null) {
                    ps.setString(14, BrokerMessage.userPropertiesToJson(message.userProperties))
                } else {
                    ps.setNull(14, Types.VARCHAR)
                }
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    // -------------------------------------------------------------------------
    // Dequeue: iterate visible messages for a client
    // -------------------------------------------------------------------------

    override fun dequeueMessages(clientId: String, callback: (BrokerMessage) -> Boolean) {
        val sql = """
            SELECT msg_id, message_uuid, topic, payload, qos, retained, publisher_id,
                   creation_time, message_expiry_interval, response_topic, correlation_data,
                   content_type, payload_format_indicator, user_properties, packet_id, stage
            FROM $tableName
            WHERE client_id = ? AND vt <= now()
              AND (message_expiry_interval IS NULL
                   OR ((EXTRACT(EPOCH FROM now()) * 1000 - creation_time) / 1000) < message_expiry_interval)
            ORDER BY msg_id ASC
        """.trimIndent()
        try {
            db.connection?.let { connection ->
                connection.prepareStatement(sql).use { ps ->
                    ps.setString(1, clientId)
                    val rs = dialect.whenNotBusy(connection) { ps.executeQuery().also { connection.commit() } }
                    while (rs.next()) {
                        val continueProcessing = callback(resultSetToBrokerMessage(rs))
                        if (!continueProcessing) break
                    }
                }
            }
        } catch (e: SQLException) {
            logger.warning("Error dequeuing messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }
    }

    // -------------------------------------------------------------------------
    // Remove messages (used by MsgDelQueue worker)
    // -------------------------------------------------------------------------

    override fun removeMessages(messages: List<Pair<String, String>>) {
        // One statement for many messages of a client is much faster than one per message.
        val (large, small) = messages.distinct().groupBy({ it.first }, { it.second }).entries
            .partition { it.value.size >= MIN_GROUP }
        try {
            db.connection?.let { connection -> dialect.transaction(connection) {
                if (small.isNotEmpty()) {
                    val sql = "DELETE FROM $tableName WHERE client_id = ? AND message_uuid = ?"
                    connection.prepareStatement(sql).use { ps ->
                        small.forEach { (clientId, messageUuids) ->
                            messageUuids.forEach { messageUuid ->
                                ps.setString(1, clientId)
                                ps.setString(2, messageUuid)
                                ps.addBatch()
                            }
                        }
                        ps.executeBatch()
                    }
                }
                if (large.isNotEmpty()) {
                    val sql = "DELETE FROM $tableName WHERE client_id = ? AND message_uuid = ANY (?)"
                    connection.prepareStatement(sql).use { ps ->
                        planForEachExecution(ps)
                        large.forEach { (clientId, messageUuids) ->
                            ps.setString(1, clientId)
                            ps.setArray(2, connection.createArrayOf("text", messageUuids.toTypedArray()))
                            ps.addBatch()
                        }
                        ps.executeBatch()
                    }
                }
                connection.commit()
            } }
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            logger.warning("Error removing messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
        }
    }

    // -------------------------------------------------------------------------
    // Fetch pending messages
    // -------------------------------------------------------------------------

    override fun fetchNextPendingMessage(clientId: String): BrokerMessage? {
        return fetchPendingMessages(clientId, 1).firstOrNull()
    }

    override fun fetchPendingMessages(clientId: String, limit: Int): List<BrokerMessage> {
        val sql = """
            SELECT msg_id, message_uuid, topic, payload, qos, retained, publisher_id,
                   creation_time, message_expiry_interval, response_topic, correlation_data,
                   content_type, payload_format_indicator, user_properties, packet_id, stage
            FROM $tableName
            WHERE client_id = ? AND vt <= now()
              AND (message_expiry_interval IS NULL
                   OR ((EXTRACT(EPOCH FROM now()) * 1000 - creation_time) / 1000) < message_expiry_interval)
            ORDER BY msg_id ASC
            LIMIT ?
        """.trimIndent()
        return try {
            db.connection?.let { connection -> dialect.whenNotBusy(connection) {
                val resultVal = connection.prepareStatement(sql).use { ps ->
                    ps.setString(1, clientId)
                    ps.setInt(2, limit)
                    val rs = ps.executeQuery()
                    val messages = mutableListOf<BrokerMessage>()
                    while (rs.next()) {
                        messages.add(resultSetToBrokerMessage(rs))
                    }
                    messages
                }
                connection.commit()
                resultVal
            } } ?: emptyList()
        } catch (e: SQLException) {
            logger.warning("Error fetching pending messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
            try { db.connection?.rollback() } catch (_: Exception) {}
            emptyList()
        }
    }

    // -------------------------------------------------------------------------
    // Atomic fetch-and-lock using CTE with FOR UPDATE SKIP LOCKED + VT update
    // -------------------------------------------------------------------------

    override fun fetchAndLockPendingMessages(clientId: String, limit: Int): List<BrokerMessage> {
        val fetchSql = """
            SELECT msg_id, message_uuid, topic, payload, qos, retained, publisher_id,
                   creation_time, message_expiry_interval, response_topic, correlation_data,
                   content_type, payload_format_indicator, user_properties, packet_id, stage
            FROM $tableName
            WHERE client_id = ? AND vt <= clock_timestamp()
              AND (message_expiry_interval IS NULL
                   OR ((EXTRACT(EPOCH FROM clock_timestamp()) * 1000 - creation_time) / 1000) < message_expiry_interval)
            ORDER BY msg_id ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
        """.trimIndent()
        val lockSql = """
            UPDATE $tableName SET vt = clock_timestamp() + make_interval(secs => ?), read_ct = read_ct + 1
            WHERE msg_id = ANY (?)
        """.trimIndent()
        var fetched = 0
        return try {
            db.connection?.let { connection -> dialect.transaction(connection) {
                val messages = mutableListOf<BrokerMessage>()
                val msgIds = mutableListOf<Long>()

                connection.prepareStatement(fetchSql).use { ps ->
                    planForEachExecution(ps)
                    ps.setString(1, clientId)
                    ps.setInt(2, limit)
                    val rs = ps.executeQuery()
                    var bytes = 0L
                    while (bytes < MAX_FETCH_BYTES && rs.next()) {
                        msgIds.add(rs.getLong("msg_id"))
                        val message = resultSetToBrokerMessage(rs)
                        messages.add(message)
                        bytes += message.payload.size
                    }
                }

                fetched = msgIds.size
                if (msgIds.isNotEmpty()) {
                    connection.prepareStatement(lockSql).use { ps ->
                        planForEachExecution(ps)
                        ps.setInt(1, visibilityTimeoutSeconds)
                        ps.setArray(2, connection.createArrayOf("bigint", msgIds.toTypedArray()))
                        ps.executeUpdate()
                    }
                }

                dialect.commit(connection, logger)
                messages
            } } ?: emptyList()
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            // The lock counts with the whole message, and the last one can have any size
            if (dialect.isTooLarge(e) && fetched > 1) return fetchAndLockPendingMessages(clientId, fetched / 2)
            logger.warning("Error in atomic fetch-and-lock [${e.message}] [${Utils.getCurrentFunctionName()}]")
            emptyList()
        }
    }

    // -------------------------------------------------------------------------
    // Mark in-flight: extend visibility timeout
    // -------------------------------------------------------------------------

    override fun markMessageInFlight(clientId: String, messageUuid: String) {
        val sql = "UPDATE $tableName SET vt = now() + make_interval(secs => ?), read_ct = read_ct + 1 WHERE client_id = ? AND message_uuid = ? AND vt <= now()"
        try {
            db.connection?.let { connection -> dialect.transaction(connection) {
                connection.prepareStatement(sql).use { ps ->
                    ps.setInt(1, visibilityTimeoutSeconds)
                    ps.setString(2, clientId)
                    ps.setString(3, messageUuid)
                    ps.executeUpdate()
                }
                connection.commit()
            } }
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            logger.warning("Error marking message in-flight [${e.message}] [${Utils.getCurrentFunctionName()}]")
        }
    }

    override fun markMessagesInFlight(clientId: String, messageUuids: List<String>) {
        if (messageUuids.isEmpty()) return
        val sql = "UPDATE $tableName SET vt = now() + make_interval(secs => ?), read_ct = read_ct + 1 WHERE client_id = ? AND message_uuid = ANY (?) AND vt <= now()"
        try {
            db.connection?.let { connection -> dialect.transaction(connection) {
                connection.prepareStatement(sql).use { ps ->
                    ps.setInt(1, visibilityTimeoutSeconds)
                    ps.setString(2, clientId)
                    ps.setArray(3, connection.createArrayOf("text", messageUuids.toTypedArray()))
                    ps.executeUpdate()
                }
                connection.commit()
            } }
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            logger.warning("Error marking messages in-flight [${e.message}] [${Utils.getCurrentFunctionName()}]")
        }
    }

    // -------------------------------------------------------------------------
    // ACK = DELETE; delivered messages are not kept with a terminal status.
    // -------------------------------------------------------------------------

    override fun markMessageDelivered(clientId: String, messageUuid: String) {
        val sql = "DELETE FROM $tableName WHERE client_id = ? AND message_uuid = ?"
        try {
            db.connection?.let { connection -> dialect.transaction(connection) {
                connection.prepareStatement(sql).use { ps ->
                    ps.setString(1, clientId)
                    ps.setString(2, messageUuid)
                    ps.executeUpdate()
                }
                connection.commit()
            } }
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            logger.warning("Error deleting delivered message [${e.message}] [${Utils.getCurrentFunctionName()}]")
        }
    }

    override fun updateDeliveryStates(states: List<DeliveryState>) {
        if (states.isEmpty()) return
        try {
            // Only the last state of a message counts.
            val last = states.associateBy { it.clientId to it.messageUuid }.values.toList()
            db.connection?.let { connection -> writeDeliveryStates(connection, last) }
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            logger.warning("Error updating delivery states [${e.message}] [${Utils.getCurrentFunctionName()}]")
        }
    }

    /** Halves the states when they are too large for one commit, because an update counts with its payload. */
    private fun writeDeliveryStates(connection: Connection, states: List<DeliveryState>) {
        // For a client with many messages, one statement for all is much faster than one per
        // message, above all on MonsterDB.
        val (large, small) = states.groupBy { it.clientId to it.stage }.values
            .flatMap { it.chunked(MAX_GROUP) }
            .partition { it.size >= MIN_GROUP }
        val sql = "UPDATE $tableName SET packet_id = ?, stage = ? WHERE client_id = ? AND message_uuid = ?"
        try { dialect.transaction(connection) {
            if (small.isNotEmpty()) connection.prepareStatement(sql).use { ps ->
                small.flatten().forEach { state ->
                    ps.setInt(1, state.packetId)
                    ps.setInt(2, state.stage)
                    ps.setString(3, state.clientId)
                    ps.setString(4, state.messageUuid)
                    ps.addBatch()
                }
                ps.executeBatch()
            }
            large.forEach { updateGroup(connection, it) }
            connection.commit()
        } } catch (e: SQLException) {
            if (e.sqlState != WRITE_TOO_LARGE || states.size == 1) throw e
            connection.rollback()
            states.chunked((states.size + 1) / 2).forEach { writeDeliveryStates(connection, it) }
        }
    }

    /** Writes the states of one client that have the same stage. */
    private fun updateGroup(connection: Connection, group: List<DeliveryState>) {
        val packetIds = "WHEN ? THEN ? ".repeat(group.size)
        val sql = "UPDATE $tableName SET stage = ?, packet_id = CASE message_uuid ${packetIds}END " +
            "WHERE client_id = ? AND message_uuid = ANY (?)"
        connection.prepareStatement(sql).use { ps ->
            planForEachExecution(ps)
            var i = 1
            ps.setInt(i++, group[0].stage)
            group.forEach { state ->
                ps.setString(i++, state.messageUuid)
                ps.setInt(i++, state.packetId)
            }
            ps.setString(i++, group[0].clientId)
            ps.setArray(i, connection.createArrayOf("text", group.map { it.messageUuid }.toTypedArray()))
            ps.executeUpdate()
        }
    }

    // -------------------------------------------------------------------------
    // Reset: make in-flight messages visible again (keeps packet id and stage)
    // -------------------------------------------------------------------------

    override fun resetInFlightMessages(clientId: String) {
        val sql = "UPDATE $tableName SET vt = now(), read_ct = 0 WHERE msg_id IN " +
            "(SELECT msg_id FROM $tableName WHERE client_id = ? AND vt > now() LIMIT ?)"
        try {
            db.connection?.let { connection -> writeInParts(connection, dialect, sql, clientId) }
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            logger.warning("Error resetting in-flight messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
        }
    }

    // -------------------------------------------------------------------------
    // Purge: no-ops because ACK deletes rows and there are no orphan payload rows.
    // -------------------------------------------------------------------------

    override fun purgeDeliveredMessages(): Int = 0  // ACK = DELETE, nothing to purge

    override fun purgeExpiredMessages(): Int {
        val sql = """
            DELETE FROM $tableName
            WHERE message_expiry_interval IS NOT NULL
              AND creation_time IS NOT NULL
              AND ((EXTRACT(EPOCH FROM now()) * 1000 - creation_time) / 1000) >= message_expiry_interval
        """.trimIndent()
        return try {
            db.connection?.let { connection -> dialect.transaction(connection) {
                connection.prepareStatement(sql).use { ps ->
                    val count = ps.executeUpdate()
                    connection.commit()
                    if (count > 0) logger.fine { "Purged $count expired messages" }
                    count
                }
            } } ?: 0
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            if (dialect.isTooLarge(e)) return purgeExpiredInParts()
            logger.warning("Error purging expired messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
            0
        }
    }

    private fun purgeExpiredInParts(): Int = try {
        db.connection?.let {
            writeInParts(it, dialect, """
                DELETE FROM $tableName WHERE msg_id IN (
                    SELECT msg_id FROM $tableName
                    WHERE message_expiry_interval IS NOT NULL
                      AND ((EXTRACT(EPOCH FROM now()) * 1000 - creation_time) / 1000) >= message_expiry_interval
                    LIMIT ?)
            """.trimIndent())
        } ?: 0
    } catch (e: SQLException) {
        try { db.connection?.rollback() } catch (_: SQLException) {}
        logger.warning("Error purging expired messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
        0
    }

    override fun purgeQueuedMessages() {
        // No-op: single-table design has no orphaned messages
    }

    // -------------------------------------------------------------------------
    // Delete all messages for a client
    // -------------------------------------------------------------------------

    override fun deleteClientMessages(clientId: String) {
        val sql = "DELETE FROM $tableName WHERE msg_id IN " +
            "(SELECT msg_id FROM $tableName WHERE client_id = ? LIMIT ?)"
        try {
            db.connection?.let { connection -> writeInParts(connection, dialect, sql, clientId) }
        } catch (e: SQLException) {
            try { db.connection?.rollback() } catch (_: SQLException) {}
            logger.warning("Error deleting client messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
        }
    }

    // -------------------------------------------------------------------------
    // Count
    // -------------------------------------------------------------------------

    override fun countQueuedMessages(): Long {
        val sql = "SELECT COUNT(*) FROM $tableName"
        return try {
            DriverManager.getConnection(dialect.connectionUrl(url), username, password).use { connection ->
                connection.prepareStatement(sql).use { ps ->
                    ps.executeQuery().use { rs ->
                        if (rs.next()) rs.getLong(1) else 0L
                    }
                }
            }
        } catch (e: SQLException) {
            logger.warning("Error counting queued messages [${e.message}] [${Utils.getCurrentFunctionName()}]")
            0L
        }
    }

    override fun countQueuedMessagesForClient(clientId: String): Long {
        val sql = "SELECT COUNT(*) FROM $tableName WHERE client_id = ? AND vt <= now()"
        return try {
            DriverManager.getConnection(dialect.connectionUrl(url), username, password).use { connection ->
                connection.prepareStatement(sql).use { ps ->
                    ps.setString(1, clientId)
                    ps.executeQuery().use { rs ->
                        if (rs.next()) rs.getLong(1) else 0L
                    }
                }
            }
        } catch (e: SQLException) {
            logger.warning("Error counting queued messages for client $clientId [${e.message}] [${Utils.getCurrentFunctionName()}]")
            0L
        }
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    private fun resultSetToBrokerMessage(rs: ResultSet): BrokerMessage {
        val messageExpiryIntervalRaw = rs.getLong("message_expiry_interval")
        val messageExpiryInterval = if (rs.wasNull()) null else messageExpiryIntervalRaw
        val payloadFormatIndicatorRaw = rs.getInt("payload_format_indicator")
        val payloadFormatIndicator = if (rs.wasNull()) null else payloadFormatIndicatorRaw

        val userPropsJson = rs.getString("user_properties")
        // Ordered [key, value] array; rows written by older versions hold a JSON object
        val userProperties = BrokerMessage.userPropertiesFromJson(userPropsJson)
        val packetIdRaw = rs.getInt("packet_id")
        val packetId = if (rs.wasNull()) null else packetIdRaw
        val stage = if (packetId == null) 0 else rs.getInt("stage")

        return BrokerMessage(
            messageUuid = rs.getString("message_uuid"),
            messageId = packetId ?: 0,
            topicName = rs.getString("topic"),
            payload = rs.getBytes("payload") ?: ByteArray(0),
            qosLevel = rs.getInt("qos"),
            isRetain = rs.getBoolean("retained"),
            isDup = stage >= 1, // sent before: re-delivery with DUP=1 ([MQTT-3.3.1-1])
            isQueued = true,
            clientId = rs.getString("publisher_id") ?: "",
            time = java.time.Instant.ofEpochMilli(rs.getLong("creation_time")),
            messageExpiryInterval = messageExpiryInterval,
            responseTopic = rs.getString("response_topic"),
            correlationData = rs.getBytes("correlation_data"),
            contentType = rs.getString("content_type"),
            payloadFormatIndicator = payloadFormatIndicator,
            userProperties = userProperties,
            deliveryStage = stage
        )
    }
}
