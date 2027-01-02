package at.rocworks.stores.postgres

import at.rocworks.Const
import at.rocworks.Utils
import at.rocworks.handlers.ArchiveGroup
import at.rocworks.stores.ArchiveGroupConfig
import at.rocworks.stores.DatabaseConnectionConfig
import at.rocworks.stores.DatabaseConnectionType
import at.rocworks.stores.IArchiveConfigStore
import at.rocworks.stores.MessageStoreType
import at.rocworks.stores.MessageArchiveType
import io.vertx.core.AbstractVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.json.JsonObject
import io.vertx.core.json.JsonArray
import java.sql.*
import java.util.concurrent.Callable

class ArchiveConfigStorePostgres(
    private val url: String,
    private val username: String,
    private val password: String,
    private val schema: String? = null,
    private val dialect: PostgresDialect = PostgresDialect.PostgreSQL
): AbstractVerticle(), IArchiveConfigStore {
    private val logger = Utils.getLogger(this::class.java)

    private val configTableName = "archiveconfigs"
    private val connectionTableName = "databaseconnections"


    override fun getType(): String = dialect.storeType

    private val db = object : PostgresConnection(logger, url, username, password, dialect) {
        override fun init(connection: Connection): Future<Void> {
            val promise = Promise.promise<Void>()
            try {
                connection.autoCommit = false

                // Create and set PostgreSQL schema if specified
                if (!schema.isNullOrBlank()) {
                    connection.createStatement().use { stmt ->
                        // Create schema if it doesn't exist
                        stmt.execute("CREATE SCHEMA IF NOT EXISTS \"$schema\"")
                        // Set search_path to the specified schema
                        stmt.execute("SET search_path TO \"$schema\", public")
                    }
                }

                val createTableSQL = """
                CREATE TABLE IF NOT EXISTS $configTableName (
                    name VARCHAR(255) PRIMARY KEY,
                    enabled BOOLEAN NOT NULL,
                    topic_filter JSONB NOT NULL,
                    retained_only BOOLEAN NOT NULL,
                    last_val_type VARCHAR(50) NOT NULL,
                    archive_type VARCHAR(50) NOT NULL,
                    last_val_retention VARCHAR(50),
                    archive_retention VARCHAR(50),
                    purge_interval VARCHAR(50),
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    payload_format VARCHAR(20) DEFAULT 'DEFAULT',
                    database_connection_name VARCHAR(255),
                    redis_db_number INTEGER,
                    queue_type VARCHAR(50) DEFAULT 'NONE',
                    queue_size INTEGER DEFAULT 100000,
                    bulk_size INTEGER DEFAULT 4000,
                    bulk_timeout_ms BIGINT DEFAULT 250,
                    queue_disk_path VARCHAR(255) DEFAULT 'data/queue',
                    last_val_read_only BOOLEAN NOT NULL DEFAULT FALSE,
                    archive_read_only BOOLEAN NOT NULL DEFAULT FALSE
                );
                """.trimIndent()

                connection.createStatement().use { statement ->
                    statement.executeUpdate(createTableSQL)
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS database_connection_name VARCHAR(255)")
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS redis_db_number INTEGER")
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS queue_type VARCHAR(50) DEFAULT 'NONE'")
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS queue_size INTEGER DEFAULT 100000")
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS bulk_size INTEGER DEFAULT 4000")
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS bulk_timeout_ms BIGINT DEFAULT 250")
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS queue_disk_path VARCHAR(255) DEFAULT 'data/queue'")
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS last_val_read_only BOOLEAN NOT NULL DEFAULT FALSE")
                    statement.executeUpdate("ALTER TABLE $configTableName ADD COLUMN IF NOT EXISTS archive_read_only BOOLEAN NOT NULL DEFAULT FALSE")
                    statement.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS $connectionTableName (
                            name VARCHAR(255) PRIMARY KEY,
                            type VARCHAR(50) NOT NULL,
                            url TEXT NOT NULL,
                            username TEXT,
                            password TEXT,
                            database_name TEXT,
                            schema_name TEXT,
                            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        )
                    """.trimIndent())
                }
                connection.commit()
                logger.fine("Archive config table is ready [${Utils.getCurrentFunctionName()}]")
                promise.complete()
            } catch (e: Exception) {
                logger.severe("Error in getting archive config table ready: ${e.message} [${Utils.getCurrentFunctionName()}]")
                promise.fail(e)
            }
            return promise.future()
        }
    }

    override fun start(startPromise: Promise<Void>) {
        db.start(vertx, startPromise)
    }

    override fun getAllArchiveGroups(): Future<List<ArchiveGroupConfig>> {
        val promise = Promise.promise<List<ArchiveGroupConfig>>()

        vertx.executeBlocking(Callable {
            val archiveGroups = mutableListOf<ArchiveGroupConfig>()
            val sql = "SELECT name, enabled, topic_filter, retained_only, last_val_type, archive_type, last_val_retention, archive_retention, purge_interval, payload_format, database_connection_name, redis_db_number, queue_type, queue_size, bulk_size, bulk_timeout_ms, queue_disk_path, last_val_read_only, archive_read_only FROM $configTableName ORDER BY name"

            try {
                db.connection?.let { connection ->
                    connection.prepareStatement(sql).use { preparedStatement ->
                        val resultSet = preparedStatement.executeQuery()
                        while (resultSet.next()) {
                            val name = resultSet.getString("name")
                            val enabled = resultSet.getBoolean("enabled")
                            val topicFilterJson = resultSet.getString("topic_filter")
                            val retainedOnly = resultSet.getBoolean("retained_only")
                            val lastValType = resultSet.getString("last_val_type")
                            val archiveType = resultSet.getString("archive_type")
                            val lastValRetention = resultSet.getString("last_val_retention")
                            val archiveRetention = resultSet.getString("archive_retention")
                            val purgeInterval = resultSet.getString("purge_interval")

                            val topicFilter = try {
                                JsonArray(topicFilterJson).list.map { it.toString() }
                            } catch (e: Exception) {
                                JsonObject(topicFilterJson).getJsonArray("filters")?.list?.map { it.toString() } ?: emptyList()
                            }

                            val payloadFormatStr = resultSet.getString("payload_format")
                            val payloadFormat = at.rocworks.stores.PayloadFormat.parse(payloadFormatStr)

                            val queueType = try { resultSet.getString("queue_type") } catch (e: Exception) { null } ?: "NONE"
                            val queueSize = try { resultSet.getInt("queue_size") } catch (e: Exception) { 0 }.let { if (it <= 0) 100000 else it }
                            val bulkSize = try { resultSet.getInt("bulk_size") } catch (e: Exception) { 0 }.let { if (it <= 0) 4000 else it }
                            val bulkTimeoutMs = try { resultSet.getLong("bulk_timeout_ms") } catch (e: Exception) { 0L }.let { if (it <= 0L) 250L else it }
                            val queueDiskPath = try { resultSet.getString("queue_disk_path") } catch (e: Exception) { null } ?: "data/queue"
                            val lastValReadOnly = try { resultSet.getBoolean("last_val_read_only") } catch (e: Exception) { false }
                            val archiveReadOnly = try { resultSet.getBoolean("archive_read_only") } catch (e: Exception) { false }

                            val archiveGroup = ArchiveGroup(
                                name = name,
                                topicFilter = topicFilter,
                                retainedOnly = retainedOnly,
                                lastValType = MessageStoreType.valueOf(lastValType),
                                archiveType = MessageArchiveType.valueOf(archiveType),
                                payloadFormat = payloadFormat,
                                lastValRetentionMs = Utils.parseDuration(lastValRetention),
                                archiveRetentionMs = Utils.parseDuration(archiveRetention),
                                purgeIntervalMs = Utils.parseDuration(purgeInterval),
                                lastValRetentionStr = lastValRetention,
                                archiveRetentionStr = archiveRetention,
                                purgeIntervalStr = purgeInterval,
                                databaseConnectionName = try { resultSet.getString("database_connection_name") } catch (e: Exception) { null },
                                redisDbNumber = try { resultSet.getObject("redis_db_number") as? Int } catch (e: Exception) { null },
                                databaseConfig = JsonObject(),
                                queueType = queueType,
                                queueSize = queueSize,
                                bulkSize = bulkSize,
                                bulkTimeoutMs = bulkTimeoutMs,
                                queueDiskPath = queueDiskPath,
                                lastValReadOnly = lastValReadOnly,
                                archiveReadOnly = archiveReadOnly
                            )
                            archiveGroups.add(ArchiveGroupConfig(archiveGroup, enabled))
                        }
                    }
                    connection.commit()
                } ?: run {
                    logger.severe("Getting archive groups not possible without database connection! [${Utils.getCurrentFunctionName()}]")
                }
            } catch (e: SQLException) {
                logger.warning("Error fetching archive groups: ${e.message} [${Utils.getCurrentFunctionName()}]")
                try { db.connection?.rollback() } catch (_: Exception) {}
            }

            archiveGroups
        }).onComplete { result ->
            if (result.succeeded()) {
                promise.complete(result.result())
            } else {
                logger.severe("Error in getAllArchiveGroups: ${result.cause()?.message}")
                promise.complete(emptyList())
            }
        }

        return promise.future()
    }

    override fun getArchiveGroup(name: String): Future<ArchiveGroupConfig?> {
        val promise = Promise.promise<ArchiveGroupConfig?>()

        vertx.executeBlocking(Callable {
            val sql = "SELECT name, enabled, topic_filter, retained_only, last_val_type, archive_type, last_val_retention, archive_retention, purge_interval, payload_format, database_connection_name, redis_db_number, queue_type, queue_size, bulk_size, bulk_timeout_ms, queue_disk_path, last_val_read_only, archive_read_only FROM $configTableName WHERE name = ?"

            try {
                db.connection?.let { connection ->
                    val resultVal = connection.prepareStatement(sql).use { preparedStatement ->
                        preparedStatement.setString(1, name)
                        val resultSet = preparedStatement.executeQuery()
                        if (resultSet.next()) {
                            val enabled = resultSet.getBoolean("enabled")
                            val topicFilterJson = resultSet.getString("topic_filter")
                            val retainedOnly = resultSet.getBoolean("retained_only")
                            val lastValType = resultSet.getString("last_val_type")
                            val archiveType = resultSet.getString("archive_type")
                            val lastValRetention = resultSet.getString("last_val_retention")
                            val archiveRetention = resultSet.getString("archive_retention")
                            val purgeInterval = resultSet.getString("purge_interval")

                            val topicFilter = try {
                                JsonArray(topicFilterJson).list.map { it.toString() }
                            } catch (e: Exception) {
                                JsonObject(topicFilterJson).getJsonArray("filters")?.list?.map { it.toString() } ?: emptyList()
                            }

                            val payloadFormatStr = resultSet.getString("payload_format")
                            val payloadFormat = at.rocworks.stores.PayloadFormat.parse(payloadFormatStr)

                            val queueType = try { resultSet.getString("queue_type") } catch (e: Exception) { null } ?: "NONE"
                            val queueSize = try { resultSet.getInt("queue_size") } catch (e: Exception) { 0 }.let { if (it <= 0) 100000 else it }
                            val bulkSize = try { resultSet.getInt("bulk_size") } catch (e: Exception) { 0 }.let { if (it <= 0) 4000 else it }
                            val bulkTimeoutMs = try { resultSet.getLong("bulk_timeout_ms") } catch (e: Exception) { 0L }.let { if (it <= 0L) 250L else it }
                            val queueDiskPath = try { resultSet.getString("queue_disk_path") } catch (e: Exception) { null } ?: "data/queue"
                            val lastValReadOnly = try { resultSet.getBoolean("last_val_read_only") } catch (e: Exception) { false }
                            val archiveReadOnly = try { resultSet.getBoolean("archive_read_only") } catch (e: Exception) { false }

                            val archiveGroup = ArchiveGroup(
                                name = name,
                                topicFilter = topicFilter,
                                retainedOnly = retainedOnly,
                                lastValType = MessageStoreType.valueOf(lastValType),
                                archiveType = MessageArchiveType.valueOf(archiveType),
                                payloadFormat = payloadFormat,
                                lastValRetentionMs = Utils.parseDuration(lastValRetention),
                                archiveRetentionMs = Utils.parseDuration(archiveRetention),
                                purgeIntervalMs = Utils.parseDuration(purgeInterval),
                                lastValRetentionStr = lastValRetention,
                                archiveRetentionStr = archiveRetention,
                                purgeIntervalStr = purgeInterval,
                                databaseConnectionName = try { resultSet.getString("database_connection_name") } catch (e: Exception) { null },
                                redisDbNumber = try { resultSet.getObject("redis_db_number") as? Int } catch (e: Exception) { null },
                                databaseConfig = JsonObject(),
                                queueType = queueType,
                                queueSize = queueSize,
                                bulkSize = bulkSize,
                                bulkTimeoutMs = bulkTimeoutMs,
                                queueDiskPath = queueDiskPath,
                                lastValReadOnly = lastValReadOnly,
                                archiveReadOnly = archiveReadOnly
                            )
                            ArchiveGroupConfig(archiveGroup, enabled)
                        } else {
                            null
                        }
                    }
                    connection.commit()
                    resultVal
                } ?: run {
                    logger.severe("Getting archive group not possible without database connection! [${Utils.getCurrentFunctionName()}]")
                    null
                }
            } catch (e: SQLException) {
                logger.warning("Error fetching archive group $name: ${e.message} [${Utils.getCurrentFunctionName()}]")
                try { db.connection?.rollback() } catch (_: Exception) {}
                null
            }
        }).onComplete { result ->
            if (result.succeeded()) {
                promise.complete(result.result())
            } else {
                logger.severe("Error in getArchiveGroup: ${result.cause()?.message}")
                promise.complete(null)
            }
        }

        return promise.future()
    }

    override fun saveArchiveGroup(archiveGroup: ArchiveGroup, enabled: Boolean): Future<Boolean> {
        val promise = Promise.promise<Boolean>()

        vertx.executeBlocking(Callable {
            val sql = """
                INSERT INTO $configTableName
                (name, enabled, topic_filter, retained_only, last_val_type, archive_type, last_val_retention, archive_retention, purge_interval, payload_format, database_connection_name, redis_db_number, queue_type, queue_size, bulk_size, bulk_timeout_ms, queue_disk_path, last_val_read_only, archive_read_only, updated_at)
                VALUES (?, ?, ?::jsonb, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT (name) DO UPDATE SET
                    enabled = EXCLUDED.enabled,
                    topic_filter = EXCLUDED.topic_filter,
                    retained_only = EXCLUDED.retained_only,
                    last_val_type = EXCLUDED.last_val_type,
                    archive_type = EXCLUDED.archive_type,
                    last_val_retention = EXCLUDED.last_val_retention,
                    archive_retention = EXCLUDED.archive_retention,
                    purge_interval = EXCLUDED.purge_interval,
                    payload_format = EXCLUDED.payload_format,
                    database_connection_name = EXCLUDED.database_connection_name,
                    redis_db_number = EXCLUDED.redis_db_number,
                    queue_type = EXCLUDED.queue_type,
                    queue_size = EXCLUDED.queue_size,
                    bulk_size = EXCLUDED.bulk_size,
                    bulk_timeout_ms = EXCLUDED.bulk_timeout_ms,
                    queue_disk_path = EXCLUDED.queue_disk_path,
                    last_val_read_only = EXCLUDED.last_val_read_only,
                    archive_read_only = EXCLUDED.archive_read_only,
                    updated_at = CURRENT_TIMESTAMP
            """.trimIndent()

            try {
                db.connection?.let { connection -> dialect.transaction(connection) {
                    connection.prepareStatement(sql).use { preparedStatement ->
                        val topicFilterJson = JsonArray(archiveGroup.topicFilter).encode()

                        val lastValRetention = archiveGroup.getLastValRetention()
                        val archiveRetention = archiveGroup.getArchiveRetention()
                        val purgeInterval = archiveGroup.getPurgeInterval()

                        preparedStatement.setString(1, archiveGroup.name)
                        preparedStatement.setBoolean(2, enabled)
                        preparedStatement.setString(3, topicFilterJson)
                        preparedStatement.setBoolean(4, archiveGroup.retainedOnly)
                        preparedStatement.setString(5, archiveGroup.getLastValType().name)
                        preparedStatement.setString(6, archiveGroup.getArchiveType().name)
                        preparedStatement.setString(7, lastValRetention)
                        preparedStatement.setString(8, archiveRetention)
                        preparedStatement.setString(9, purgeInterval)
                        preparedStatement.setString(10, archiveGroup.payloadFormat.name)
                        preparedStatement.setString(11, archiveGroup.getDatabaseConnectionName())
                        archiveGroup.getRedisDbNumber()?.let { preparedStatement.setInt(12, it) } ?: preparedStatement.setNull(12, Types.INTEGER)
                        preparedStatement.setString(13, archiveGroup.queueType)
                        preparedStatement.setInt(14, archiveGroup.queueSize)
                        preparedStatement.setInt(15, archiveGroup.bulkSize)
                        preparedStatement.setLong(16, archiveGroup.bulkTimeoutMs)
                        preparedStatement.setString(17, archiveGroup.queueDiskPath)
                        preparedStatement.setBoolean(18, archiveGroup.lastValReadOnly)
                        preparedStatement.setBoolean(19, archiveGroup.archiveReadOnly)

                        val rowsAffected = preparedStatement.executeUpdate()
                        connection.commit()
                        rowsAffected > 0
                    }
                } } ?: run {
                    logger.severe("Saving archive group not possible without database connection! [${Utils.getCurrentFunctionName()}]")
                    false
                }
            } catch (e: SQLException) {
                logger.warning("Error saving archive group ${archiveGroup.name}: ${e.message} [${Utils.getCurrentFunctionName()}]")
                try {
                    db.connection?.rollback()
                    logger.fine("Transaction rolled back after error [${Utils.getCurrentFunctionName()}]")
                } catch (rollbackEx: Exception) {
                    logger.warning("Error rolling back transaction: ${rollbackEx.message} [${Utils.getCurrentFunctionName()}]")
                }
                false
            }
        }).onComplete { result ->
            if (result.succeeded()) {
                promise.complete(result.result())
            } else {
                logger.severe("Error in saveArchiveGroup: ${result.cause()?.message}")
                promise.complete(false)
            }
        }

        return promise.future()
    }

    override fun updateArchiveGroup(archiveGroup: ArchiveGroup, enabled: Boolean): Future<Boolean> {
        return saveArchiveGroup(archiveGroup, enabled) // PostgreSQL UPSERT handles both insert and update
    }

    override fun getAllDatabaseConnections(): Future<List<DatabaseConnectionConfig>> {
        val promise = Promise.promise<List<DatabaseConnectionConfig>>()
        vertx.executeBlocking(Callable {
            val connections = mutableListOf<DatabaseConnectionConfig>()
            val sql = "SELECT name, type, url, username, password, database_name, schema_name, created_at, updated_at FROM $connectionTableName ORDER BY name"
            try {
                db.connection?.let { connection ->
                    connection.prepareStatement(sql)?.use { statement ->
                        val rs = statement.executeQuery()
                        while (rs.next()) connections.add(resultSetToDatabaseConnection(rs))
                    }
                    connection.commit()
                }
            } catch (e: SQLException) {
                logger.warning("Error fetching database connections: ${e.message}")
                try { db.connection?.rollback() } catch (_: Exception) {}
            }
            connections
        }).onComplete { result ->
            if (result.succeeded()) promise.complete(result.result()) else promise.complete(emptyList())
        }
        return promise.future()
    }

    override fun getDatabaseConnection(name: String): Future<DatabaseConnectionConfig?> {
        val promise = Promise.promise<DatabaseConnectionConfig?>()
        vertx.executeBlocking(Callable {
            val sql = "SELECT name, type, url, username, password, database_name, schema_name, created_at, updated_at FROM $connectionTableName WHERE name = ?"
            try {
                db.connection?.let { connection ->
                    val resultVal = connection.prepareStatement(sql)?.use { statement ->
                        statement.setString(1, name)
                        val rs = statement.executeQuery()
                        if (rs.next()) resultSetToDatabaseConnection(rs) else null
                    }
                    connection.commit()
                    resultVal
                }
            } catch (e: SQLException) {
                logger.warning("Error fetching database connection '$name': ${e.message}")
                try { db.connection?.rollback() } catch (_: Exception) {}
                null
            }
        }).onComplete { result ->
            if (result.succeeded()) promise.complete(result.result()) else promise.complete(null)
        }
        return promise.future()
    }

    override fun saveDatabaseConnection(connection: DatabaseConnectionConfig): Future<Boolean> {
        val promise = Promise.promise<Boolean>()
        vertx.executeBlocking(Callable {
            val sql = """
                INSERT INTO $connectionTableName
                (name, type, url, username, password, database_name, schema_name, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT (name) DO UPDATE SET
                    type = EXCLUDED.type,
                    url = EXCLUDED.url,
                    username = EXCLUDED.username,
                    password = EXCLUDED.password,
                    database_name = EXCLUDED.database_name,
                    schema_name = EXCLUDED.schema_name,
                    updated_at = CURRENT_TIMESTAMP
            """.trimIndent()
            try {
                db.connection?.let { database -> dialect.transaction(database) { database.prepareStatement(sql).use { statement ->
                    statement.setString(1, connection.name)
                    statement.setString(2, connection.type.name)
                    statement.setString(3, connection.url)
                    statement.setString(4, connection.username)
                    statement.setString(5, connection.password)
                    statement.setString(6, connection.database)
                    statement.setString(7, connection.schema)
                    val rowsAffected = statement.executeUpdate()
                    database.commit()
                    rowsAffected > 0
                } } } ?: false
            } catch (e: SQLException) {
                logger.warning("Error saving database connection '${connection.name}': ${e.message}")
                try { db.connection?.rollback() } catch (_: Exception) {}
                false
            }
        }).onComplete { result ->
            if (result.succeeded()) promise.complete(result.result()) else promise.complete(false)
        }
        return promise.future()
    }

    override fun deleteDatabaseConnection(name: String): Future<Boolean> {
        val promise = Promise.promise<Boolean>()
        vertx.executeBlocking(Callable {
            try {
                db.connection?.let { database -> dialect.transaction(database) { database.prepareStatement("DELETE FROM $connectionTableName WHERE name = ?").use { statement ->
                    statement.setString(1, name)
                    val rowsAffected = statement.executeUpdate()
                    database.commit()
                    rowsAffected > 0
                } } } ?: false
            } catch (e: SQLException) {
                logger.warning("Error deleting database connection '$name': ${e.message}")
                try { db.connection?.rollback() } catch (_: Exception) {}
                false
            }
        }).onComplete { result ->
            if (result.succeeded()) promise.complete(result.result()) else promise.complete(false)
        }
        return promise.future()
    }

    private fun resultSetToDatabaseConnection(rs: ResultSet): DatabaseConnectionConfig {
        return DatabaseConnectionConfig(
            name = rs.getString("name"),
            type = DatabaseConnectionType.valueOf(rs.getString("type")),
            url = rs.getString("url"),
            username = rs.getString("username"),
            password = rs.getString("password"),
            database = rs.getString("database_name"),
            schema = rs.getString("schema_name"),
            createdAt = try { rs.getTimestamp("created_at")?.toInstant()?.toString() } catch (e: Exception) { null },
            updatedAt = try { rs.getTimestamp("updated_at")?.toInstant()?.toString() } catch (e: Exception) { null }
        )
    }

    override fun deleteArchiveGroup(name: String): Future<Boolean> {
        val promise = Promise.promise<Boolean>()

        vertx.executeBlocking(Callable {
            val sql = "DELETE FROM $configTableName WHERE name = ?"

            try {
                db.connection?.let { connection -> dialect.transaction(connection) {
                    connection.prepareStatement(sql).use { preparedStatement ->
                        preparedStatement.setString(1, name)
                        val rowsAffected = preparedStatement.executeUpdate()
                        connection.commit()
                        rowsAffected > 0
                    }
                } } ?: run {
                    logger.severe("Deleting archive group not possible without database connection! [${Utils.getCurrentFunctionName()}]")
                    false
                }
            } catch (e: SQLException) {
                logger.warning("Error deleting archive group $name: ${e.message} [${Utils.getCurrentFunctionName()}]")
                try {
                    db.connection?.rollback()
                    logger.info("Transaction rolled back after error [${Utils.getCurrentFunctionName()}]")
                } catch (rollbackEx: Exception) {
                    logger.warning("Error rolling back transaction: ${rollbackEx.message} [${Utils.getCurrentFunctionName()}]")
                }
                false
            }
        }).onComplete { result ->
            if (result.succeeded()) {
                promise.complete(result.result())
            } else {
                logger.severe("Error in deleteArchiveGroup: ${result.cause()?.message}")
                promise.complete(false)
            }
        }

        return promise.future()
    }

    override suspend fun tableExists(): Boolean {
        return try {
            db.connection?.let { connection ->
                val sql = "SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = ?"
                val resultVal = connection.prepareStatement(sql).use { preparedStatement ->
                    preparedStatement.setString(1, configTableName)
                    val resultSet = preparedStatement.executeQuery()
                    resultSet.next()
                }
                connection.commit()
                resultVal
            } ?: false
        } catch (e: SQLException) {
            logger.warning("Error checking if table [$configTableName] exists: ${e.message}")
            try { db.connection?.rollback() } catch (_: Exception) {}
            false
        }
    }
}
