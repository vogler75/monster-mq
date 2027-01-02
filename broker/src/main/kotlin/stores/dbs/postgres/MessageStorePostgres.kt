package at.rocworks.stores.postgres

import at.rocworks.Const
import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.stores.IMessageStoreExtended
import at.rocworks.stores.MessageStoreType
import at.rocworks.stores.PayloadFormat
import at.rocworks.data.PurgeResult
import io.vertx.core.AbstractVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import java.sql.*
import java.time.Instant

class MessageStorePostgres(
    private val name: String,
    private val url: String,
    private val username: String,
    private val password: String,
    private val schema: String? = null,
    private val payloadFormat: PayloadFormat = PayloadFormat.DEFAULT,
    private val dialect: PostgresDialect = PostgresDialect.PostgreSQL
): AbstractVerticle(), IMessageStoreExtended {
    private val logger = Utils.getLogger(this::class.java, name)
    private val tableName = name.lowercase()

    private companion object {
        const val MAX_FIXED_TOPIC_LEVELS = 9
        val FIXED_TOPIC_COLUMN_NAMES = (0 until MAX_FIXED_TOPIC_LEVELS).map { "topic_${it+1}" }
        val ALL_PK_COLUMNS = FIXED_TOPIC_COLUMN_NAMES + "topic_r"
        val MQTT5_PROPERTY_COLUMNS = listOf(
            "payload_format_indicator INT", "content_type TEXT", "response_topic TEXT",
            "correlation_data BYTEA", "user_properties TEXT"
        )

        fun splitTopic(topicName: String): Triple<List<String>, List<String>, String> {
            val levels = Utils.getTopicLevels(topicName)
            val first = levels.take(MAX_FIXED_TOPIC_LEVELS)
            val rest = levels.drop(MAX_FIXED_TOPIC_LEVELS)
            val last = levels.last()
            return Triple(first, rest, last)
        }
    }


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

                connection.createStatement().use { statement ->
                    val pkColumnsString = ALL_PK_COLUMNS.joinToString(", ")
                    val fixedTopicColumns = FIXED_TOPIC_COLUMN_NAMES.joinToString(", ") { "$it text NOT NULL" }
                    statement.executeUpdate("""
                    CREATE TABLE IF NOT EXISTS $tableName (
                        topic text, -- full topic for                     
                        ${fixedTopicColumns}, -- topic levels for wildcard matching                        
                        topic_r text[] NOT NULL, -- remaining topic levels
                        topic_l text NOT NULL, -- last level of the topic
                        time TIMESTAMPTZ,                    
                        payload_blob BYTEA,
                        payload_json JSONB,
                        qos INT,
                        retained BOOLEAN,
                        client_id VARCHAR(65535), 
                        message_uuid VARCHAR(36),
                        creation_time BIGINT,
                        message_expiry_interval BIGINT,
                        payload_format_indicator INT,
                        content_type TEXT,
                        response_topic TEXT,
                        correlation_data BYTEA,
                        user_properties TEXT,
                        PRIMARY KEY (topic)
                    )
                    """.trimIndent())
                    statement.executeUpdate("""
                    CREATE INDEX IF NOT EXISTS ${tableName}_topic ON $tableName ($pkColumnsString)
                    """.trimIndent())
                    
                    // Migrate existing tables: Add Phase 5 columns if they don't exist
                    try {
                        statement.executeUpdate("""
                        ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS creation_time BIGINT
                        """.trimIndent())
                        statement.executeUpdate("""
                        ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS message_expiry_interval BIGINT
                        """.trimIndent())
                        logger.fine("Phase 5 migration: Added expiry columns to $tableName")
                        // MQTT 5 properties of retained messages ([MQTT-3.3.2-17], [MQTT-3.3.2-20])
                        for (column in MQTT5_PROPERTY_COLUMNS) {
                            statement.executeUpdate("ALTER TABLE $tableName ADD COLUMN IF NOT EXISTS $column")
                        }
                    } catch (e: Exception) {
                        logger.fine("Phase 5 migration: Columns may already exist: ${e.message}")
                    }
                    
                    connection.commit()
                    logger.fine("Message store [$name] is ready [${Utils.getCurrentFunctionName()}]")
                    promise.complete()
                }
            } catch (e: Exception) {
                logger.severe("Error in creating table [$name]: ${e.message} [${Utils.getCurrentFunctionName()}]")
                promise.fail(e)
            }
            return promise.future()
        }
    }

    override fun getName(): String = name
    override fun getType(): MessageStoreType = MessageStoreType.valueOf(dialect.storeType)

    override fun getConnectionStatus(): Boolean = db.getConnectionStatus()

    override fun start(startPromise: Promise<Void>) {
        db.start(vertx, startPromise)
    }

    override fun stopStore(): Future<Void> {
        return db.stop()
    }

    override fun stop(stopPromise: Promise<Void>) {
        db.stop().onComplete { stopPromise.complete() }
    }

    override fun get(topicName: String): BrokerMessage? {
        try {
            db.connection?.let { connection -> dialect.whenNotBusy(connection) {
                val sql = """SELECT payload_blob, qos, retained, client_id, message_uuid, creation_time, message_expiry_interval,
                             payload_format_indicator, content_type, response_topic, correlation_data, user_properties FROM $tableName 
                             WHERE topic = ?"""
                val resultVal = connection.prepareStatement(sql).use { preparedStatement ->
                    preparedStatement.setString(1, topicName)
                    val resultSet = preparedStatement.executeQuery()
                    if (resultSet.next()) {
                        val payload = resultSet.getBytes(1)
                        val qos = resultSet.getInt(2)
                        val retained = resultSet.getBoolean(3)
                        val clientId = resultSet.getString(4)
                        val messageUuid = resultSet.getString(5)

                        BrokerMessage(
                            messageUuid = messageUuid,
                            messageId = 0,
                            topicName = topicName,
                            payload = payload,
                            qosLevel = qos,
                            isRetain = retained,
                            isQueued = false,
                            clientId = clientId,
                            isDup = false,
                            time = resultSet.getObject(6)?.let { java.time.Instant.ofEpochMilli((it as Number).toLong()) } ?: java.time.Instant.now(),
                            messageExpiryInterval = (resultSet.getObject(7) as Number?)?.toLong(),
                            payloadFormatIndicator = (resultSet.getObject(8) as Number?)?.toInt(),
                            contentType = resultSet.getString(9),
                            responseTopic = resultSet.getString(10),
                            correlationData = resultSet.getBytes(11),
                            userProperties = BrokerMessage.userPropertiesFromJson(resultSet.getString(12))
                        )
                    } else null
                }
                connection.commit()
                resultVal
            } }?.let { return it }
        } catch (e: SQLException) {
            logger.severe("Error fetching data for topic [$topicName]: ${e.message} [${Utils.getCurrentFunctionName()}]")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }
        return null
    }

    override fun getAsync(topicName: String, callback: (BrokerMessage?) -> Unit) {
        // Use Vertx to execute database query asynchronously
        vertx.executeBlocking<BrokerMessage?> {
            get(topicName)
        }.onComplete { result ->
            if (result.succeeded()) {
                callback(result.result())
            } else {
                logger.severe("Error in async get for topic [$topicName]: ${result.cause()?.message}")
                callback(null)
            }
        }
    }

    override fun addAll(messages: List<BrokerMessage>) {
        val sql = """INSERT INTO $tableName (topic, ${FIXED_TOPIC_COLUMN_NAMES.joinToString(", ")}, topic_r, topic_l,
                   time, payload_blob, payload_json, qos, retained, client_id, message_uuid, creation_time, message_expiry_interval,
                   payload_format_indicator, content_type, response_topic, correlation_data, user_properties) 
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::JSONB, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) 
                   ON CONFLICT (topic) DO UPDATE 
                   SET time = EXCLUDED.time, 
                   payload_blob = EXCLUDED.payload_blob, 
                   payload_json = EXCLUDED.payload_json,
                   qos = EXCLUDED.qos, 
                   retained = EXCLUDED.retained, 
                   client_id = EXCLUDED.client_id, 
                   message_uuid = EXCLUDED.message_uuid,
                   creation_time = EXCLUDED.creation_time,
                   message_expiry_interval = EXCLUDED.message_expiry_interval,
                   payload_format_indicator = EXCLUDED.payload_format_indicator,
                   content_type = EXCLUDED.content_type,
                   response_topic = EXCLUDED.response_topic,
                   correlation_data = EXCLUDED.correlation_data,
                   user_properties = EXCLUDED.user_properties
                   """

        try {
            db.connection?.let { connection -> dialect.writeMessages(connection, messages, payloadFormat == PayloadFormat.JSON, logger) { part, asJson ->
                connection.prepareStatement(sql).use { preparedStatement ->
                    part.forEach { message ->
                        val (first, rest, last) = splitTopic(message.topicName)
                        preparedStatement.setString(1, message.topicName)
                        repeat(MAX_FIXED_TOPIC_LEVELS) { preparedStatement.setString(it + 2, first.getOrNull(it) ?: "") }
                        preparedStatement.setArray(MAX_FIXED_TOPIC_LEVELS + 2, connection.createArrayOf("text", rest.toTypedArray()))
                        preparedStatement.setString(MAX_FIXED_TOPIC_LEVELS + 3, last)
                        preparedStatement.setTimestamp(MAX_FIXED_TOPIC_LEVELS + 4, Timestamp.from(message.time))

                        // Handle payload based on configured format
                        if (asJson) {
                            val payloadJson = dialect.payloadAsJson(message)
                            if (payloadJson != null) {
                                // JSON format configured and payload is valid JSON
                                if (dialect.keepsPayloadOfJson) preparedStatement.setBytes(MAX_FIXED_TOPIC_LEVELS + 5, message.payload)
                                else preparedStatement.setNull(MAX_FIXED_TOPIC_LEVELS + 5, Types.BINARY) // payload_blob = NULL
                                preparedStatement.setString(MAX_FIXED_TOPIC_LEVELS + 6, payloadJson) // payload_json = JSON
                            } else {
                                // JSON format configured but payload is not valid JSON - store as binary
                                preparedStatement.setBytes(MAX_FIXED_TOPIC_LEVELS + 5, message.payload)
                                preparedStatement.setNull(MAX_FIXED_TOPIC_LEVELS + 6, Types.VARCHAR) // payload_json = NULL
                            }
                        } else {
                            // DEFAULT format - store only as binary
                            preparedStatement.setBytes(MAX_FIXED_TOPIC_LEVELS + 5, message.payload)
                            preparedStatement.setNull(MAX_FIXED_TOPIC_LEVELS + 6, Types.VARCHAR) // payload_json = NULL
                        }

                        preparedStatement.setInt(MAX_FIXED_TOPIC_LEVELS + 7, message.qosLevel)
                        preparedStatement.setBoolean(MAX_FIXED_TOPIC_LEVELS + 8, message.isRetain)
                        preparedStatement.setString(MAX_FIXED_TOPIC_LEVELS + 9, message.clientId)
                        preparedStatement.setString(MAX_FIXED_TOPIC_LEVELS + 10, message.messageUuid)
                        preparedStatement.setLong(MAX_FIXED_TOPIC_LEVELS + 11, message.time.toEpochMilli())
                        if (message.messageExpiryInterval != null) {
                            preparedStatement.setLong(MAX_FIXED_TOPIC_LEVELS + 12, message.messageExpiryInterval)
                        } else {
                            preparedStatement.setNull(MAX_FIXED_TOPIC_LEVELS + 12, Types.BIGINT)
                        }
                        if (message.payloadFormatIndicator != null) {
                            preparedStatement.setInt(MAX_FIXED_TOPIC_LEVELS + 13, message.payloadFormatIndicator)
                        } else {
                            preparedStatement.setNull(MAX_FIXED_TOPIC_LEVELS + 13, Types.INTEGER)
                        }
                        preparedStatement.setString(MAX_FIXED_TOPIC_LEVELS + 14, message.contentType)
                        preparedStatement.setString(MAX_FIXED_TOPIC_LEVELS + 15, message.responseTopic)
                        preparedStatement.setBytes(MAX_FIXED_TOPIC_LEVELS + 16, message.correlationData)
                        preparedStatement.setString(MAX_FIXED_TOPIC_LEVELS + 17, BrokerMessage.userPropertiesToJson(message.userProperties))
                        preparedStatement.addBatch()
                    }
                    preparedStatement.executeBatch()
                }
                connection.commit()
            } }
        } catch (e: SQLException) {
            logger.severe("Error inserting batch data [${e.errorCode}] [${e.message}] [${Utils.getCurrentFunctionName()}]")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }
    }

    override fun delAll(topics: List<String>) {
        val sql = "DELETE FROM $tableName WHERE topic = ?"
        try {
            db.connection?.let { connection -> dialect.transaction(connection) {
                connection.prepareStatement(sql).use { preparedStatement ->
                    for (topic in topics) {
                        preparedStatement.setString(1, topic)
                        preparedStatement.addBatch()
                    }
                    preparedStatement.executeBatch()
                }
                connection.commit()
            } }
        } catch (e: SQLException) {
            logger.severe("Error deleting batch data [${e.message}] [${Utils.getCurrentFunctionName()}]")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }
    }

    override fun findMatchingMessages(topicName: String, callback: (BrokerMessage) -> Boolean) {
        val levels = Utils.getTopicLevels(topicName)
        val filter = levels.mapIndexed { index, level ->
            when (level) {
                "+", "#" -> null
                else -> {
                    if (index >= MAX_FIXED_TOPIC_LEVELS) {
                        Pair("topic_r[${index - MAX_FIXED_TOPIC_LEVELS + 1}] = ?", level)
                    } else {
                        Pair(FIXED_TOPIC_COLUMN_NAMES[index] + " = ?", level)
                    }
                }
            }
        }.filterNotNull()
        try {
            db.connection?.let { connection ->
                val where = filter.joinToString(" AND ") { it.first }.ifEmpty { "1=1" } +
                        (if (topicName.endsWith("#")) ""
                        else {
                            if (levels.size < MAX_FIXED_TOPIC_LEVELS) {
                                " AND " + FIXED_TOPIC_COLUMN_NAMES[levels.size] + " = ''"
                            } else {
                                " AND COALESCE(ARRAY_LENGTH(topic_r, 1),0) = " + (levels.size - MAX_FIXED_TOPIC_LEVELS)
                            }
                        })
                val sql = "SELECT topic, payload_blob, qos, client_id, message_uuid, creation_time, message_expiry_interval, " +
                          "payload_format_indicator, content_type, response_topic, correlation_data, user_properties " +
                          "FROM $tableName WHERE $where"
                logger.fine { "SQL: $sql [${Utils.getCurrentFunctionName()}]" }
                connection.prepareStatement(sql).use { preparedStatement ->
                    filter.forEachIndexed { i, x -> preparedStatement.setString(i + 1, x.second) }
                    val resultSet = dialect.whenNotBusy(connection) { preparedStatement.executeQuery().also { connection.commit() } }
                    val currentTimeMillis = System.currentTimeMillis()
                    while (resultSet.next()) {
                        val topic = resultSet.getString(1)
                        val payload = resultSet.getBytes(2)
                        val qos = resultSet.getInt(3)
                        val clientId = resultSet.getString(4)
                        val messageUuid = resultSet.getString(5)
                        val creationTime = resultSet.getLong(6)
                        val messageExpiryInterval = resultSet.getObject(7) as Long?
                        
                        // Phase 5: Check if message has expired
                        if (messageExpiryInterval != null && messageExpiryInterval >= 0) {
                            val ageSeconds = (currentTimeMillis - creationTime) / 1000
                            if (ageSeconds >= messageExpiryInterval) {
                                continue // Skip expired message
                            }
                        }
                        
                        val message = BrokerMessage(
                            messageUuid = messageUuid,
                            messageId = 0,
                            topicName = topic,
                            payload = payload,
                            qosLevel = qos,
                            isRetain = true,
                            isDup = false,
                            isQueued = false,
                            clientId = clientId,
                            time = java.time.Instant.ofEpochMilli(creationTime),
                            messageExpiryInterval = messageExpiryInterval,
                            payloadFormatIndicator = (resultSet.getObject(8) as? Number)?.toInt(),
                            contentType = resultSet.getString(9),
                            responseTopic = resultSet.getString(10),
                            correlationData = resultSet.getBytes(11),
                            userProperties = BrokerMessage.userPropertiesFromJson(resultSet.getString(12))
                        )
                        callback(message)
                    }
                }
            }
        } catch (e: SQLException) {
            logger.severe("Error finding data for topic [$topicName]: ${e.message} [${Utils.getCurrentFunctionName()}]")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }
    }

    override fun findMatchingTopics(topicPattern: String, callback: (String) -> Boolean) {
        // For database stores, provide a basic implementation that uses the existing topic structure
        // This could be optimized further with specific SQL queries for topic browsing
        val levels = Utils.getTopicLevels(topicPattern)
        val isWildcardPattern = topicPattern.contains("+") || topicPattern.contains("#")

        try {
            db.connection?.let { connection ->
                val sql = if (isWildcardPattern) {
                    // For wildcard patterns, need to implement topic tree-like logic at SQL level
                    // For now, fall back to using findMatchingMessages and extract unique topic paths
                    val patternLevels = levels.size
                    val hasMultiLevel = topicPattern.contains("#")
                    val hasSingleLevel = topicPattern.contains("+")

                    // Build a query that returns topics matching the pattern structure
                    when {
                        hasSingleLevel && !hasMultiLevel -> {
                            // Handle single-level wildcard (+)
                            // Return all topics matching the prefix, let extraction logic handle grouping
                            val whereClause = levels.mapIndexed { index, level ->
                                when (level) {
                                    "+" -> null  // Skip wildcard levels
                                    else -> {
                                        if (index < MAX_FIXED_TOPIC_LEVELS) {
                                            "${FIXED_TOPIC_COLUMN_NAMES[index]} = ?"
                                        } else {
                                            "topic_r[${index - MAX_FIXED_TOPIC_LEVELS + 1}] = ?"
                                        }
                                    }
                                }
                            }.filterNotNull().joinToString(" AND ")

                            "SELECT DISTINCT topic FROM $tableName WHERE ${whereClause.ifEmpty { "1=1" }}"
                        }
                        else -> {
                            // Fallback for complex patterns: select all topics and filter in application
                            "SELECT DISTINCT topic FROM $tableName"
                        }
                    }
                } else {
                    // Exact match
                    "SELECT topic FROM $tableName WHERE topic = ?"
                }

                connection.prepareStatement(sql).use { preparedStatement ->
                    if (!isWildcardPattern) {
                        preparedStatement.setString(1, topicPattern)
                    } else if (topicPattern.contains("+") && !topicPattern.contains("#")) {
                        // Set parameters for single-level wildcard query
                        var paramIndex = 1
                        levels.forEachIndexed { index, level ->
                            if (level != "+") {
                                preparedStatement.setString(paramIndex++, level)
                            }
                        }
                    }

                    val resultSet = dialect.whenNotBusy(connection) { preparedStatement.executeQuery().also { connection.commit() } }
                    val uniqueTopics = mutableSetOf<String>()

                    while (resultSet.next()) {
                        val topic = resultSet.getString(1)

                        if (isWildcardPattern) {
                            // Apply topic tree browsing logic to extract the correct level
                            val browseResult = extractBrowseTopicFromPattern(topic, topicPattern)
                            if (browseResult != null && !uniqueTopics.contains(browseResult)) {
                                uniqueTopics.add(browseResult)
                                if (!callback(browseResult)) break
                            }
                        } else {
                            if (!callback(topic)) break
                        }
                    }
                }
            }
        } catch (e: SQLException) {
            logger.severe("Error finding topics for pattern [$topicPattern]: ${e.message} [${Utils.getCurrentFunctionName()}]")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }
    }

    /**
     * Extract the topic level to show based on the browse pattern
     * Same logic as in QueryResolver but moved here for database stores
     */
    private fun extractBrowseTopicFromPattern(messageTopic: String, pattern: String): String? {
        val patternLevels = Utils.getTopicLevels(pattern)
        val messageLevels = Utils.getTopicLevels(messageTopic)

        // Find the index of the wildcard in the pattern
        val wildcardIndex = patternLevels.indexOfFirst { it == "+" || it == "#" }
        if (wildcardIndex == -1) {
            // No wildcard, should match exactly
            return if (messageTopic == pattern) messageTopic else null
        }

        // Check if the message topic has enough levels to match the pattern up to wildcard
        if (messageLevels.size < wildcardIndex) {
            return null
        }

        // Check if the prefix matches
        for (i in 0 until wildcardIndex) {
            if (patternLevels[i] != messageLevels[i]) {
                return null
            }
        }

        // For single-level wildcard (+), return the topic up to the next level
        if (patternLevels[wildcardIndex] == "+") {
            // Return the topic up to and including the level that matches the +
            if (messageLevels.size > wildcardIndex) {
                return messageLevels.take(wildcardIndex + 1).joinToString("/")
            }
        }

        // For multi-level wildcard (#), return the full topic
        if (patternLevels[wildcardIndex] == "#") {
            return messageTopic
        }

        return null
    }

    override fun findTopicsByName(name: String, ignoreCase: Boolean, namespace: String): List<String> {
        val resultTopics = mutableListOf<String>()
        // Convert wildcards: * -> % (any chars), + -> _ (single char)
        // If no wildcards present, wrap with % to do substring search (more intuitive)
        val hasWildcards = name.contains("*") || name.contains("+")
        val sqlSearchPattern = if (hasWildcards) {
            name.replace("*", "%").replace("+", "_")
        } else {
            "%$name%" // No wildcards = substring search
        }
        val sqlNamespacePattern = if (namespace.isEmpty()) "%" else "$namespace/%"

        val sql = """
        SELECT topic
        FROM $tableName AS t 
        WHERE topic_l <> '${Const.CONFIG_TOPIC}'
        AND ${if (ignoreCase) "LOWER(topic)" else "topic"} LIKE ${if (ignoreCase) "LOWER(?)" else "?"}        
        AND ${if (ignoreCase) "LOWER(topic)" else "topic"} LIKE ${if (ignoreCase) "LOWER(?)" else "?"} 
        ORDER BY topic
        """.trimIndent()

        logger.fine { "findTopicsByName SQL: $sql with pattern '$sqlSearchPattern' [${Utils.getCurrentFunctionName()}]" }

        try {
            db.connection?.let { connection ->
                connection.prepareStatement(sql).use { preparedStatement ->
                    preparedStatement.setString(1, sqlNamespacePattern)
                    preparedStatement.setString(2, sqlSearchPattern)
                    val resultSet = preparedStatement.executeQuery()
                    while (resultSet.next()) {
                        val fullTopic = resultSet.getString("topic") ?: ""
                        resultTopics.add(fullTopic)
                    }
                }
                connection.commit()
            }
        } catch (e: SQLException) {
            logger.severe("Error finding topics by name: ${e.message}")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }

        logger.fine { "findTopicsByName result: ${resultTopics.size} topics found [${Utils.getCurrentFunctionName()}]" }
        return resultTopics
    }

    override fun findTopicsByConfig(config: String, description: String, ignoreCase: Boolean, namespace: String): List<Pair<String, String>> {
        val resultTopics = mutableListOf<Pair<String, String>>()
        val sqlSearchPattern = description
        val sqlNamespacePattern = if (namespace.isEmpty()) "%" else "$namespace/%"

        val sql = """
        SELECT RTRIM(topic, '/${Const.CONFIG_TOPIC}') AS topic, payload_json AS config, payload_json AS config
        FROM $tableName
        WHERE topic_l = '${Const.CONFIG_TOPIC}' 
        AND ${if (ignoreCase) "LOWER(topic)" else "topic"} LIKE ${if (ignoreCase) "LOWER(?)" else "?"}
        AND payload_json->>'${config}' ${if (ignoreCase) "~* ?" else "~ ?"}   
        ORDER BY topic
        """.trimIndent()

        logger.fine { "findTopicsByDescription SQL: $sql with pattern '$sqlSearchPattern' [${Utils.getCurrentFunctionName()}]" }

        try {
            db.connection?.let { connection ->
                connection.prepareStatement(sql).use { preparedStatement ->
                    preparedStatement.setString(1, sqlNamespacePattern)
                    preparedStatement.setString(2, sqlSearchPattern)
                    val resultSet = preparedStatement.executeQuery()
                    while (resultSet.next()) {
                        val fullTopic = resultSet.getString("topic") ?: ""
                        val configJson = resultSet.getString("config") ?: ""
                        resultTopics.add(Pair(fullTopic, configJson))
                    }
                }
                connection.commit()
            }
        } catch (e: SQLException) {
            logger.severe("Error finding topics by config: ${e.message}")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }

        logger.fine { "findTopicsByConfig result: ${resultTopics.size} topics found [${Utils.getCurrentFunctionName()}]" }
        return resultTopics
    }
    
    override fun purgeOldMessages(olderThan: Instant): PurgeResult {
        val startTime = System.currentTimeMillis()
        var deletedCount = 0
        
        logger.fine { "Starting purge for [$name] - removing messages older than $olderThan" }
        
        try {
            db.connection?.let { connection ->
                deletedCount = dialect.deleteRows(connection, tableName, "topic", "time < ?") { it.setTimestamp(1, Timestamp.from(olderThan)) }
            }
        } catch (e: SQLException) {
            logger.severe("Error purging old messages from [$name]: ${e.message}")
            try { db.connection?.rollback() } catch (_: Exception) {}
        }
        
        val elapsedTimeMs = System.currentTimeMillis() - startTime
        val result = PurgeResult(deletedCount, elapsedTimeMs)
        
        logger.fine { "Purge completed for [$name]: deleted ${result.deletedCount} messages in ${result.elapsedTimeMs}ms" }
        
        return result
    }

    override fun dropStorage(): Boolean {
        return try {
            db.connection?.let { connection ->
                val sql = "DROP TABLE IF EXISTS $tableName CASCADE"
                connection.prepareStatement(sql).use { preparedStatement ->
                    preparedStatement.executeUpdate()
                }
                connection.commit()
                logger.fine("Dropped table [$tableName] for message store [$name]")
                true
            } ?: false
        } catch (e: SQLException) {
            logger.severe("Error dropping table [$tableName] for message store [$name]: ${e.message}")
            try { db.connection?.rollback() } catch (_: Exception) {}
            false
        }
    }

    override suspend fun tableExists(): Boolean {
        return try {
            db.connection?.let { connection ->
                val sql = "SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = ?"
                val resultVal = connection.prepareStatement(sql).use { preparedStatement ->
                    preparedStatement.setString(1, tableName)
                    val resultSet = preparedStatement.executeQuery()
                    resultSet.next()
                }
                connection.commit()
                resultVal
            } ?: false
        } catch (e: SQLException) {
            logger.warning("Error checking if table [$tableName] exists: ${e.message}")
            try { db.connection?.rollback() } catch (_: Exception) {}
            false
        }
    }

    override suspend fun createTable(): Boolean {
        return try {
            db.connection?.let { connection ->
                connection.autoCommit = false
                connection.createStatement().use { statement ->
                    val pkColumnsString = ALL_PK_COLUMNS.joinToString(", ")
                    val fixedTopicColumns = FIXED_TOPIC_COLUMN_NAMES.joinToString(", ") { "$it text NOT NULL" }
                    statement.executeUpdate("""
                    CREATE TABLE IF NOT EXISTS $tableName (
                        topic text, -- full topic for
                        ${fixedTopicColumns}, -- topic levels for wildcard matching
                        topic_r text[] NOT NULL, -- remaining topic levels
                        topic_l text NOT NULL, -- last level of the topic
                        time TIMESTAMPTZ,
                        payload_blob BYTEA,
                        payload_json JSONB,
                        qos INT,
                        retained BOOLEAN,
                        client_id VARCHAR(65535),
                        message_uuid VARCHAR(36),
                        PRIMARY KEY (topic)
                    )
                    """.trimIndent())
                    statement.executeUpdate("""
                    CREATE INDEX IF NOT EXISTS ${tableName}_topic ON $tableName ($pkColumnsString)
                    """.trimIndent())
                    connection.commit()
                    logger.fine("Message store table [$name] initialized (created or already exists) [${Utils.getCurrentFunctionName()}]")
                }
                true
            } ?: false
        } catch (e: Exception) {
            logger.warning("Error creating table: ${e.message}")
            try { db.connection?.rollback() } catch (_: Exception) {}
            false
        }
    }
}