package at.rocworks.extensions

import at.rocworks.Utils
import at.rocworks.auth.UserManager
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.SessionHandler
import at.rocworks.stores.IKafkaQueueStore
import io.vertx.core.AbstractVerticle
import io.vertx.core.Promise
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.core.net.NetServerOptions
import io.vertx.core.net.NetSocket
import java.nio.charset.StandardCharsets
import java.util.zip.CRC32

import at.rocworks.Monster
import at.rocworks.stores.DeviceConfig
import at.rocworks.stores.IDeviceConfigStore
import io.vertx.core.Future
import at.rocworks.handlers.KafkaProducedMessages
import at.rocworks.data.TopicTree

class KafkaProtocolServer(
    private val configJson: JsonObject,
    private val kafkaStore: IKafkaQueueStore,
    private val sessionHandler: SessionHandler,
    private val userManager: UserManager,
    private val deviceConfigStore: IDeviceConfigStore? = null
) : AbstractVerticle() {
    private val logger = Utils.getLogger(this::class.java)

    private val kafkaConfig = configJson.getJsonObject("KafkaServer", JsonObject())
    private val host = kafkaConfig.getString("host", "0.0.0.0")
    private val port = kafkaConfig.getInteger("port", 9092)
    private val rawAdvertisedHost = kafkaConfig.getString("advertisedHost") ?: kafkaConfig.getString("advertised_host") ?: host
    private val advertisedPort = kafkaConfig.getInteger("advertisedPort") ?: kafkaConfig.getInteger("advertised_port") ?: port

    private val advertisedHost: String = if (rawAdvertisedHost == "0.0.0.0") {
        resolveLocalIp()
    } else {
        rawAdvertisedHost
    }

    private fun resolveLocalIp(): String {
        return try {
            val clusterManager = Monster.getClusterManager()
            if (clusterManager != null) {
                val hz = clusterManager.hazelcastInstance
                val hostString = hz.cluster.localMember.socketAddress.hostString
                if (!hostString.isNullOrEmpty() && hostString != "0.0.0.0") {
                    return hostString
                }
            }
            val localAddress = java.net.InetAddress.getLocalHost().hostAddress
            if (localAddress == "0.0.0.0" || localAddress == "127.0.0.1") {
                "localhost"
            } else {
                localAddress
            }
        } catch (e: Exception) {
            "localhost"
        }
    }

    private val configuredTopics = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()
    private val activeStreams = java.util.concurrent.CopyOnWriteArrayList<KafkaStreamConfig>()

    override fun start(startPromise: Promise<Void>) {
        // Load static and dynamic configured topics/streams
        refreshConfiguredTopics().onComplete { ar ->
            if (ar.failed()) {
                logger.warning("Failed to perform initial Kafka configured topics load: ${ar.cause()?.message}")
            }
            
            val serverOptions = NetServerOptions()
                .setHost(host)
                .setPort(port)
                .setTcpNoDelay(true)

            val server = vertx.createNetServer(serverOptions)
            server.connectHandler { socket ->
                KafkaConnection(socket).start()
            }

            server.listen().onComplete { result ->
                if (result.succeeded()) {
                    logger.info("Apache Kafka protocol server listening on $host:$port")
                    
                    startPromise.complete()
                } else {
                    logger.severe("Failed to start Kafka protocol server on $host:$port: ${result.cause()?.message}")
                    startPromise.fail(result.cause())
                }
            }
        }
    }

    private fun refreshConfiguredTopics(): Future<Void> {
        // The streams of this server instance (configuration changes redeploy the server)
        val newStreams = mutableListOf<KafkaStreamConfig>()
        val streamsConfig = kafkaConfig.getJsonArray("streams", io.vertx.core.json.JsonArray())
        streamsConfig.forEach { stream ->
            val streamObj = stream as JsonObject
            val topicFilter = streamObj.getString("topicFilter")
            val streamName = streamObj.getString("streamName") ?: topicFilter
            val allowWrite = streamObj.getBoolean("allowWrite", true)
            if (!streamName.isNullOrBlank() && !topicFilter.isNullOrBlank()) {
                newStreams.add(KafkaStreamConfig(streamName, topicFilter, allowWrite))
            }
        }
        updateActiveStreams(newStreams)
        return Future.succeededFuture()
    }

    private fun updateActiveStreams(newStreams: List<KafkaStreamConfig>) {
        activeStreams.clear()
        activeStreams.addAll(newStreams)
        
        configuredTopics.clear()
        newStreams.forEach { stream ->
            configuredTopics.add(stream.streamName)
        }
        
        logger.info("Updated active Kafka streams: ${activeStreams.map { "${it.streamName} -> ${it.topicFilter} (allowWrite=${it.allowWrite})" }}")
    }

    private fun isWriteAllowed(topic: String, msgTopic: String): Boolean {
        // Find all configured streams for this Kafka topic
        val matchingStreams = activeStreams.filter { it.streamName == topic }
        
        // "Otherwise it can publish to any topic."
        if (matchingStreams.isEmpty()) {
            return true
        }
        
        // Check if there is at least one matching stream config that allows write and matches the filter
        return matchingStreams.any { stream ->
            stream.allowWrite && at.rocworks.data.TopicTree.matches(stream.topicFilter, msgTopic)
        }
    }

    private inner class KafkaConnection(private val socket: NetSocket) {
        private var closed = false
        private var inputBuffer = Buffer.buffer()
        private var authenticated = !userManager.isUserManagementEnabled()
        private var username: String? = null
        private var saslHandshakeReceived = false
        private var saslHandshakeVersion = 0
        private var authenticating = false

        private val pendingResponseQueue = java.util.ArrayDeque<PendingResponse>()

        fun start() {
            socket.handler { buf ->
                inputBuffer.appendBuffer(buf)
                processInput()
            }

            socket.closeHandler {
                cleanup()
            }

            socket.exceptionHandler { err ->
                logger.fine("Kafka client socket error: ${err.message}")
                close()
            }
        }

        private fun processInput() {
            while (inputBuffer.length() >= 4 && !closed && !authenticating) {
                val size = inputBuffer.getInt(0)
                if (size <= 0 || size > 10 * 1024 * 1024) { // Max 10MB sanity check
                    close()
                    break
                }
                if (inputBuffer.length() < size + 4) {
                    // Packet not fully received yet
                    break
                }

                // Slice the complete packet
                val packet = inputBuffer.slice(4, size + 4)
                
                // Advance inputBuffer to the remaining portion safely by copying remaining bytes
                val remainingLen = inputBuffer.length() - (size + 4)
                inputBuffer = if (remainingLen > 0) {
                    Buffer.buffer(inputBuffer.getBytes(size + 4, inputBuffer.length()))
                } else {
                    Buffer.buffer()
                }

                try {
                    if (saslHandshakeReceived && saslHandshakeVersion == 0 && !authenticated) {
                        // SaslHandshake v0: the client sends raw PLAIN tokens (no Kafka request framing)
                        handleRawSaslPlainToken(packet)
                    } else {
                        handleRequest(packet)
                    }
                } catch (e: Exception) {
                    logger.severe("Error handling Kafka request packet: ${e.message}")
                    e.printStackTrace()
                    close()
                }
            }
        }

        private fun handleRequest(packet: Buffer) {
            val reader = KafkaBufferReader(packet)
            val apiKey = reader.readShort()
            val apiVersion = reader.readShort()
            val correlationId = reader.readInt()
            val clientId = reader.readString()

            logger.finest { "Received Kafka Request: apiKey=$apiKey, apiVersion=$apiVersion, correlationId=$correlationId, clientId=$clientId" }

            val pending = PendingResponse(correlationId)
            synchronized(pendingResponseQueue) {
                pendingResponseQueue.add(pending)
            }

            if (userManager.isUserManagementEnabled() && !authenticated) {
                val apiKeyInt = apiKey.toInt()
                if (apiKeyInt != 18 && apiKeyInt != 17 && apiKeyInt != 36) {
                    logger.warning("Unauthenticated Kafka request rejected (apiKey=$apiKey, clientId=$clientId). Closing connection.")
                    close()
                    return
                }
            }

            val response = KafkaBufferWriter()
            response.writeInt(correlationId) // First field in response is always correlationId

            when (apiKey.toInt()) {
                0 -> handleProduce(apiVersion, reader, response, clientId, correlationId)
                18 -> handleApiVersions(apiVersion, response)
                3 -> handleMetadata(apiVersion, reader, response)
                10 -> handleFindCoordinator(apiVersion, reader, response)
                2 -> handleListOffsets(apiVersion, reader, response)
                8 -> handleOffsetCommit(apiVersion, reader, response)
                9 -> handleOffsetFetch(apiVersion, reader, response)
                1 -> handleFetch(apiVersion, reader, response)
                11 -> handleJoinGroup(apiVersion, reader, response)
                12 -> handleHeartbeat(apiVersion, reader, response)
                13 -> handleLeaveGroup(apiVersion, reader, response)
                14 -> handleSyncGroup(apiVersion, reader, response)
                17 -> handleSaslHandshake(apiVersion, reader, response)
                36 -> handleSaslAuthenticate(apiVersion, reader, response)
                32 -> handleDescribeConfigs(apiVersion, reader, response)
                else -> {
                    logger.warning("Unsupported Kafka API Key: $apiKey")
                    close()
                }
            }
        }

        private fun handleApiVersions(apiVersion: Short, response: KafkaBufferWriter) {
            // A version above 0 is answered with UNSUPPORTED_VERSION (35) and the v0-shaped
            // key list (KIP-511), so clients fall back to ApiVersions v0
            response.writeShort(if (apiVersion.toInt() > 0) 35 else 0)

            // API Keys Array
            response.writeInt(15) // We support 15 APIs

            // Produce
            response.writeShort(0)  // key
            response.writeShort(0)  // min version
            response.writeShort(7)  // max version

            // Fetch
            response.writeShort(1)  // key
            response.writeShort(0)  // min version
            response.writeShort(10) // max version

            // ListOffsets
            response.writeShort(2)  // key
            response.writeShort(0)  // min version
            response.writeShort(3)  // max version

            // Metadata
            response.writeShort(3)  // key
            response.writeShort(0)  // min version
            response.writeShort(4)  // max version (Support V0-V4)

            // OffsetCommit
            response.writeShort(8)  // key
            response.writeShort(0)  // min version
            response.writeShort(7)  // max version

            // OffsetFetch
            response.writeShort(9)  // key
            response.writeShort(0)  // min version
            response.writeShort(1)  // max version

            // FindCoordinator
            response.writeShort(10) // key
            response.writeShort(0)  // min version
            response.writeShort(0)  // max version

            // JoinGroup
            response.writeShort(11) // key
            response.writeShort(0)  // min version
            response.writeShort(2)  // max version

            // Heartbeat
            response.writeShort(12) // key
            response.writeShort(0)  // min version
            response.writeShort(2)  // max version

            // LeaveGroup
            response.writeShort(13) // key
            response.writeShort(0)  // min version
            response.writeShort(2)  // max version

            // SyncGroup
            response.writeShort(14) // key
            response.writeShort(0)  // min version
            response.writeShort(2)  // max version

            // SaslHandshake
            response.writeShort(17) // key
            response.writeShort(0)  // min version
            response.writeShort(1)  // max version

            // ApiVersions
            response.writeShort(18) // key
            response.writeShort(0)  // min version
            response.writeShort(0)  // max version

            // SaslAuthenticate
            response.writeShort(36) // key
            response.writeShort(0)  // min version
            response.writeShort(1)  // max version

            // DescribeConfigs
            response.writeShort(32) // key
            response.writeShort(0)  // min version
            response.writeShort(1)  // max version

            writeResponse(response)
        }

        private fun getResourceConfigs(resourceType: Byte, resourceName: String): List<ConfigEntry> {
            return when (resourceType.toInt()) {
                2 -> { // Topic
                    listOf(
                        ConfigEntry("cleanup.policy", "delete", readOnly = false, isDefault = true, isSensitive = false, configSource = 5),
                        ConfigEntry("retention.ms", "604800000", readOnly = false, isDefault = true, isSensitive = false, configSource = 5),
                        ConfigEntry("segment.bytes", "1073741824", readOnly = false, isDefault = true, isSensitive = false, configSource = 5)
                    )
                }
                4 -> { // Broker
                    listOf(
                        ConfigEntry("zookeeper.connect", "", readOnly = true, isDefault = true, isSensitive = false, configSource = 5),
                        ConfigEntry("advertised.listeners", "PLAINTEXT://$advertisedHost:$advertisedPort", readOnly = true, isDefault = true, isSensitive = false, configSource = 5)
                    )
                }
                else -> emptyList()
            }
        }

        private fun handleDescribeConfigs(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val resourcesCount = reader.readInt()
            val resources = mutableListOf<ResourceRequest>()
            for (i in 0 until resourcesCount) {
                val resourceType = reader.readByte()
                val resourceName = reader.readString() ?: ""
                val configNamesCount = reader.readInt()
                val configNames = mutableListOf<String>()
                for (j in 0 until configNamesCount) {
                    configNames.add(reader.readString() ?: "")
                }
                resources.add(ResourceRequest(resourceType, resourceName, configNames))
            }
            
            var includeSynonyms = false
            if (apiVersion.toInt() >= 1) {
                includeSynonyms = reader.readByte() != 0.toByte()
            }

            response.writeInt(0) // throttleTimeMs
            response.writeInt(resources.size)

            resources.forEach { req ->
                response.writeShort(0) // ErrorCode: 0
                response.writeString(null) // ErrorMessage
                response.writeByte(req.type)
                response.writeString(req.name)

                val allConfigs = getResourceConfigs(req.type, req.name)
                val filteredConfigs = if (req.configNames.isNotEmpty()) {
                    allConfigs.filter { it.name in req.configNames }
                } else {
                    allConfigs
                }

                response.writeInt(filteredConfigs.size)
                filteredConfigs.forEach { entry ->
                    response.writeString(entry.name)
                    response.writeString(entry.value)
                    response.writeByte(if (entry.readOnly) 1 else 0)
                    
                    if (apiVersion.toInt() == 0) {
                        response.writeByte(if (entry.isDefault) 1 else 0)
                    } else {
                        response.writeByte(entry.configSource) // ConfigSource: 5 (Default)
                    }
                    
                    response.writeByte(if (entry.isSensitive) 1 else 0)

                    if (apiVersion.toInt() >= 1) {
                        // synonyms array: 0 elements
                        response.writeInt(0)
                    }
                }
            }

            writeResponse(response)
        }

        private fun handleMetadata(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            // Read requested topics
            val topicCount = reader.readInt()
            val requestedTopics = mutableListOf<String>()
            for (i in 0 until topicCount) {
                requestedTopics.add(reader.readString() ?: "")
            }

            // allowAutoTopicCreation is only present in version 4+
            if (apiVersion.toInt() >= 4) {
                val allowAutoTopicCreation = reader.readByte() != 0.toByte()
            }

            // In v3+, throttle_time_ms is written first
            if (apiVersion.toInt() >= 3) {
                response.writeInt(0) // throttle_time_ms = 0
            }

            // Brokers list
            response.writeInt(1) // 1 Broker
            response.writeInt(0) // Broker ID: 0
            response.writeString(advertisedHost)
            response.writeInt(advertisedPort)
            if (apiVersion.toInt() >= 1) {
                response.writeString(null) // Rack (null)
            }

            // In v2+, cluster_id is written before controller_id
            if (apiVersion.toInt() >= 2) {
                response.writeString("monstermq-cluster") // cluster_id
            }

            if (apiVersion.toInt() >= 1) {
                response.writeInt(0) // Controller ID
            }

            // If requestedTopics is empty, return all configured topic streams, else return all requested topics
            val topicsToReturn = if (requestedTopics.isEmpty()) {
                configuredTopics.toList()
            } else {
                requestedTopics
            }

            response.writeInt(topicsToReturn.size)
            topicsToReturn.forEach { topic ->
                response.writeShort(0) // No error
                response.writeString(topic)
                if (apiVersion.toInt() >= 1) {
                    response.writeByte(0) // Is internal: false
                }

                // Partitions list (always exactly Partition 0)
                response.writeInt(1)
                response.writeShort(0) // Partition error code: 0
                response.writeInt(0)  // Partition ID: 0
                response.writeInt(0)  // Leader ID: 0

                // Replicas
                response.writeInt(1)
                response.writeInt(0)

                // ISR
                response.writeInt(1)
                response.writeInt(0)
            }

            writeResponse(response)
        }


        private fun handleFindCoordinator(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val groupId = reader.readString()
            if (apiVersion.toInt() >= 1) {
                val coordinatorType = reader.readByte()
            }
            logger.fine { "Kafka client requesting coordinator for group: $groupId (version $apiVersion)" }

            if (apiVersion.toInt() >= 1) {
                response.writeInt(0) // throttleTimeMs
            }
            response.writeShort(0) // No error
            if (apiVersion.toInt() >= 1) {
                response.writeString(null) // error_message
            }

            // Coordinator Broker
            response.writeInt(0) // Broker ID: 0
            response.writeString(advertisedHost)
            response.writeInt(advertisedPort)

            writeResponse(response)
        }

        private fun handleJoinGroup(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val groupId = reader.readString()
            val sessionTimeout = reader.readInt()
            if (apiVersion.toInt() >= 1) {
                val rebalanceTimeout = reader.readInt()
            }
            val memberId = reader.readString() ?: ""
            val protocolType = reader.readString()
            val protocolCount = reader.readInt()

            var selectedProtocol = "range"
            var clientMetadata: ByteArray? = null

            for (i in 0 until protocolCount) {
                val protocolName = reader.readString() ?: ""
                val protocolMetadata = reader.readBytes()
                if (i == 0) {
                    selectedProtocol = protocolName
                    clientMetadata = protocolMetadata
                }
            }

            logger.fine { "JoinGroup request from client '$memberId' in group '$groupId' with protocol '$selectedProtocol' (version $apiVersion)" }

            // Reply JoinGroupResponse
            if (apiVersion.toInt() >= 2) {
                response.writeInt(0) // throttleTimeMs
            }
            response.writeShort(0) // error_code: 0 (No error)
            response.writeInt(1) // generation_id: 1
            response.writeString(selectedProtocol) // group_protocol

            val assignedMemberId = if (memberId.isEmpty()) "member_" + java.util.UUID.randomUUID().toString() else memberId
            response.writeString(assignedMemberId) // leader_id
            response.writeString(assignedMemberId) // member_id

            // Members array
            response.writeInt(1) // exactly 1 member (the current caller)
            response.writeString(assignedMemberId) // member_id
            response.writeBytes(clientMetadata) // member_metadata

            writeResponse(response)
        }

        private fun handleSyncGroup(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val groupId = reader.readString()
            val generationId = reader.readInt()
            val memberId = reader.readString()
            val assignmentCount = reader.readInt()

            var myAssignment: ByteArray? = null

            for (i in 0 until assignmentCount) {
                val assignedMemberId = reader.readString()
                val memberAssignment = reader.readBytes()
                if (assignedMemberId == memberId) {
                    myAssignment = memberAssignment
                }
            }

            logger.fine { "SyncGroup request from client '$memberId' in group '$groupId' (version $apiVersion)" }

            // Reply SyncGroupResponse
            if (apiVersion.toInt() >= 1) {
                response.writeInt(0) // throttleTimeMs
            }
            response.writeShort(0) // error_code: 0 (No error)
            if (myAssignment == null) {
                response.writeBytes(ByteArray(0))
            } else {
                response.writeBytes(myAssignment)
            }

            writeResponse(response)
        }

        private fun handleHeartbeat(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val groupId = reader.readString()
            val generationId = reader.readInt()
            val memberId = reader.readString()

            logger.finest { "Heartbeat request from client '$memberId' in group '$groupId' (version $apiVersion)" }

            // Reply HeartbeatResponse
            if (apiVersion.toInt() >= 1) {
                response.writeInt(0) // throttleTimeMs
            }
            response.writeShort(0) // error_code: 0 (No error)
            writeResponse(response)
        }

        private fun handleLeaveGroup(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val groupId = reader.readString()
            val memberId = reader.readString()

            logger.fine { "LeaveGroup request from client '$memberId' in group '$groupId' (version $apiVersion)" }

            // Reply LeaveGroupResponse
            if (apiVersion.toInt() >= 1) {
                response.writeInt(0) // throttleTimeMs
            }
            response.writeShort(0) // error_code: 0 (No error)
            writeResponse(response)
        }

        private fun handleListOffsets(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val replicaId = reader.readInt()

            var isolationLevel: Byte = 0
            if (apiVersion.toInt() >= 2) {
                isolationLevel = reader.readByte()
            }

            val topicCount = reader.readInt()

            val entries = mutableListOf<ListOffsetsEntry>()

            for (i in 0 until topicCount) {
                val topic = reader.readString() ?: ""
                val partitionCount = reader.readInt()
                for (j in 0 until partitionCount) {
                    val partition = reader.readInt()
                    val timestamp = reader.readLong()

                    // maxNumOffsets is ONLY present in version 0
                    if (apiVersion.toInt() == 0) {
                        val maxNumOffsets = reader.readInt()
                    }

                    if (partition != 0) {
                        // UNKNOWN_TOPIC_OR_PARTITION
                        entries.add(ListOffsetsEntry(topic, partition, 3, io.vertx.core.Future.succeededFuture(-1L)))
                    } else if (timestamp == -1L) {
                        // Requesting high watermark (latest offset): the next offset
                        entries.add(ListOffsetsEntry(topic, partition, 0,
                            kafkaStore.getLatestOffset(topic).map { it + 1 }.recover { io.vertx.core.Future.succeededFuture(0L) }))
                    } else {
                        // Requesting low watermark (earliest offset)
                        entries.add(ListOffsetsEntry(topic, partition, 0,
                            kafkaStore.getEarliestOffset(topic).recover { io.vertx.core.Future.succeededFuture(0L) }))
                    }
                }
            }

            // Wait for all database offsets to resolve
            io.vertx.core.Future.join(entries.map { it.future }).onComplete { _ ->
                if (apiVersion.toInt() >= 2) {
                    response.writeInt(0) // throttleTimeMs = 0
                }

                val byTopic = entries.groupBy { it.topic }
                response.writeInt(byTopic.size)
                byTopic.forEach { (topic, partitions) ->
                    response.writeString(topic)
                    response.writeInt(partitions.size)
                    partitions.forEach { entry ->
                        response.writeInt(entry.partition)
                        response.writeShort(entry.error)

                        val offsetVal = if (entry.error.toInt() == 0) (entry.future.result() ?: 0L) else -1L

                        if (apiVersion.toInt() == 0) {
                            // Offsets array (V0)
                            if (entry.error.toInt() == 0) {
                                response.writeInt(1)
                                response.writeLong(offsetVal)
                            } else {
                                response.writeInt(0)
                            }
                        } else {
                            // Timestamp and offset (V1+)
                            response.writeLong(-1L) // Timestamp
                            response.writeLong(offsetVal)
                        }
                    }
                }
                writeResponse(response)
            }
        }


        private fun handleOffsetCommit(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val groupId = reader.readString() ?: "default-group"

            var generationId = -1
            var memberId = ""
            if (apiVersion.toInt() >= 1) {
                generationId = reader.readInt()
                memberId = reader.readString() ?: ""
            }

            var groupInstanceId: String? = null
            if (apiVersion.toInt() >= 7) {
                groupInstanceId = reader.readString()
            }

            var retentionTimeMs: Long = -1L
            if (apiVersion.toInt() in 2..4) {
                retentionTimeMs = reader.readLong()
            }

            val topicCount = reader.readInt()

            val results = mutableListOf<OffsetCommitEntry>()

            for (i in 0 until topicCount) {
                val topic = reader.readString() ?: ""
                val partitionCount = reader.readInt()
                for (j in 0 until partitionCount) {
                    val partition = reader.readInt()
                    val offset = reader.readLong()

                    if (apiVersion.toInt() >= 6) {
                        val committedLeaderEpoch = reader.readInt()
                    }

                    if (apiVersion.toInt() == 1) {
                        val commitTimestamp = reader.readLong() // only present in v1
                    }

                    val metadata = reader.readString()

                    if (partition != 0 || !isKnownTopic(topic)) {
                        // UNKNOWN_TOPIC_OR_PARTITION
                        results.add(OffsetCommitEntry(topic, partition, 3, io.vertx.core.Future.succeededFuture()))
                    } else {
                        results.add(OffsetCommitEntry(topic, partition, 0, kafkaStore.commitOffset(groupId, topic, partition, offset)))
                    }
                }
            }

            io.vertx.core.Future.join(results.map { it.future }).onComplete { _ ->
                if (apiVersion.toInt() >= 3) {
                    response.writeInt(0) // throttleTimeMs = 0
                }
                val byTopic = results.groupBy { it.topic }
                response.writeInt(byTopic.size)
                byTopic.forEach { (topic, partitions) ->
                    response.writeString(topic)
                    response.writeInt(partitions.size)
                    partitions.forEach { entry ->
                        response.writeInt(entry.partition)
                        val code: Short = when {
                            entry.error.toInt() != 0 -> entry.error
                            entry.future.failed() -> -1 // UNKNOWN_SERVER_ERROR
                            else -> 0
                        }
                        response.writeShort(code)
                    }
                }
                writeResponse(response)
            }
        }

        private fun isKnownTopic(topic: String): Boolean = configuredTopics.contains(topic)

        private fun handleOffsetFetch(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val groupId = reader.readString() ?: "default-group"
            val topicCount = reader.readInt()

            val fetchFutures = mutableListOf<io.vertx.core.Future<Pair<Int, Long?>>>()
            val topics = mutableListOf<Pair<String, List<Int>>>()

            for (i in 0 until topicCount) {
                val topic = reader.readString() ?: ""
                val partitionCount = reader.readInt()
                val partitions = mutableListOf<Int>()
                for (j in 0 until partitionCount) {
                    val partition = reader.readInt()
                    partitions.add(partition)

                    val promise = Promise.promise<Pair<Int, Long?>>()
                    kafkaStore.getOffset(groupId, topic, partition).onComplete { ar ->
                        if (ar.succeeded()) {
                            promise.complete(Pair(partition, ar.result()))
                        } else {
                            promise.complete(Pair(partition, null))
                        }
                    }
                    fetchFutures.add(promise.future())
                }
                topics.add(Pair(topic, partitions))
            }

            io.vertx.core.Future.all(fetchFutures).onComplete { ar ->
                response.writeInt(topics.size)
                var futureIndex = 0
                for (topicPair in topics) {
                    val topic = topicPair.first
                    val partitions = topicPair.second

                    response.writeString(topic)
                    response.writeInt(partitions.size)

                    for (partition in partitions) {
                        response.writeInt(partition)

                        val offset = if (ar.succeeded()) {
                            fetchFutures[futureIndex].result().second ?: -1L
                        } else -1L
                        futureIndex++

                        response.writeLong(offset)
                        response.writeString("") // Metadata (empty)
                        response.writeShort(0) // No error
                    }
                }
                writeResponse(response)
            }
        }

        private fun handleProduce(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter, clientId: String?, correlationId: Int) {
            var transactionalId: String? = null
            if (apiVersion.toInt() >= 3) {
                transactionalId = reader.readString()
            }
            val acks = reader.readShort()
            val timeout = reader.readInt()
            val topicCount = reader.readInt()

            val parts = mutableListOf<ProducePart>()

            for (i in 0 until topicCount) {
                val topic = reader.readString() ?: ""
                val partitionCount = reader.readInt()

                for (j in 0 until partitionCount) {
                    val partition = reader.readInt()
                    val messageSetSize = reader.readInt()
                    var partitionError: Short = 0
                    val partitionMessages = mutableListOf<BrokerMessage>()

                    if (partition != 0) {
                        partitionError = 3 // UNKNOWN_TOPIC_OR_PARTITION (only partition 0 exists)
                        if (messageSetSize > 0) reader.readRawBytes(messageSetSize)
                    } else if (messageSetSize > 0) {
                        val messageSetBytes = reader.readRawBytes(messageSetSize)
                        val magic = if (messageSetBytes.size >= 17) messageSetBytes[16] else 0.toByte()

                        if (magic == 2.toByte()) {
                            // Parse RecordBatch (Magic 2)
                            val batchReader = KafkaBufferReader(Buffer.buffer(messageSetBytes))
                            while (batchReader.hasRemaining(61) && partitionError == 0.toShort()) {
                                val baseOffset = batchReader.readLong()
                                val batchLength = batchReader.readInt()
                                val partitionLeaderEpoch = batchReader.readInt()
                                val magicVal = batchReader.readByte()
                                val crc = batchReader.readInt()
                                val attributes = batchReader.readShort()
                                val lastOffsetDelta = batchReader.readInt()
                                val baseTimestamp = batchReader.readLong()
                                val maxTimestamp = batchReader.readLong()
                                val producerId = batchReader.readLong()
                                val producerEpoch = batchReader.readShort()
                                val baseSequence = batchReader.readInt()
                                val recordsCount = batchReader.readInt()

                                val compression = attributes.toInt() and 0x07
                                if (compression == 1) { // GZIP
                                    val compressedLen = batchLength - 49
                                    if (compressedLen > 0 && batchReader.hasRemaining(compressedLen)) {
                                        val compressedBytes = batchReader.readRawBytes(compressedLen)
                                        val decompressedBytes = try {
                                            decompressGzip(compressedBytes)
                                        } catch (e: Exception) {
                                            logger.severe("Failed to decompress GZIP record batch: ${e.message}")
                                            partitionError = -1 // UNKNOWN_SERVER_ERROR
                                            null
                                        }
                                        
                                        if (decompressedBytes != null) {
                                            val recordReader = KafkaBufferReader(Buffer.buffer(decompressedBytes))
                                            for (r in 0 until recordsCount) {
                                                if (recordReader.hasRemaining(1) && partitionError == 0.toShort()) {
                                                    val recordLen = recordReader.readVarint()
                                                    if (recordLen > 0 && recordReader.hasRemaining(recordLen)) {
                                                        val recordBytes = recordReader.readRawBytes(recordLen)
                                                        val innerRecordReader = KafkaBufferReader(Buffer.buffer(recordBytes))
                                                        
                                                        val recordAttributes = innerRecordReader.readByte()
                                                        val timestampDelta = innerRecordReader.readVarlong()
                                                        val offsetDelta = innerRecordReader.readVarint()
                                                        
                                                        var keyBytes: ByteArray? = null
                                                        val keyLen = innerRecordReader.readVarint()
                                                        if (keyLen > 0 && innerRecordReader.hasRemaining(keyLen)) {
                                                            keyBytes = innerRecordReader.readRawBytes(keyLen)
                                                        }
                                                        
                                                        val valueLen = innerRecordReader.readVarint()
                                                        if (valueLen > 0 && innerRecordReader.hasRemaining(valueLen)) {
                                                            val valueBytes = innerRecordReader.readRawBytes(valueLen)
                                                            val msgTopic = if (keyBytes != null) String(keyBytes, StandardCharsets.UTF_8) else topic
                                                            val authenticatedUser = username ?: "Anonymous"
                                                            val canPublish = !userManager.isUserManagementEnabled() || userManager.canPublish(authenticatedUser, msgTopic)
                                                            if (isWriteAllowed(topic, msgTopic) && canPublish) {
                                                                val brokerMsg = BrokerMessage(
                                                                    messageUuid = Utils.getUuid(),
                                                                    messageId = 0,
                                                                    topicName = msgTopic,
                                                                    payload = valueBytes,
                                                                    qosLevel = 1,
                                                                    isRetain = false,
                                                                    isDup = false,
                                                                    isQueued = false,
                                                                    clientId = clientId ?: "kafka-producer"
                                                                )
                                                                partitionMessages.add(brokerMsg)
                                                            } else {
                                                                logger.warning("Kafka producer write to topic '$topic' with key '$msgTopic' rejected: Not allowed by stream configuration or ACL permissions.")
                                                                partitionError = 29 // TopicAuthorizationFailedException
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                } else if (compression == 0) { // Uncompressed
                                    for (r in 0 until recordsCount) {
                                        if (batchReader.hasRemaining(1) && partitionError == 0.toShort()) {
                                            val recordLen = batchReader.readVarint()
                                            if (recordLen > 0 && batchReader.hasRemaining(recordLen)) {
                                                val recordBytes = batchReader.readRawBytes(recordLen)
                                                val recordReader = KafkaBufferReader(Buffer.buffer(recordBytes))
                                                
                                                val recordAttributes = recordReader.readByte()
                                                val timestampDelta = recordReader.readVarlong()
                                                val offsetDelta = recordReader.readVarint()
                                                
                                                var keyBytes: ByteArray? = null
                                                val keyLen = recordReader.readVarint()
                                                if (keyLen > 0 && recordReader.hasRemaining(keyLen)) {
                                                    keyBytes = recordReader.readRawBytes(keyLen)
                                                }
                                                
                                                val valueLen = recordReader.readVarint()
                                                if (valueLen > 0 && recordReader.hasRemaining(valueLen)) {
                                                    val valueBytes = recordReader.readRawBytes(valueLen)
                                                    val msgTopic = if (keyBytes != null) String(keyBytes, StandardCharsets.UTF_8) else topic
                                                    val authenticatedUser = username ?: "Anonymous"
                                                    val canPublish = !userManager.isUserManagementEnabled() || userManager.canPublish(authenticatedUser, msgTopic)
                                                    if (isWriteAllowed(topic, msgTopic) && canPublish) {
                                                        val brokerMsg = BrokerMessage(
                                                            messageUuid = Utils.getUuid(),
                                                            messageId = 0,
                                                            topicName = msgTopic,
                                                            payload = valueBytes,
                                                            qosLevel = 1,
                                                            isRetain = false,
                                                            isDup = false,
                                                            isQueued = false,
                                                            clientId = clientId ?: "kafka-producer"
                                                        )
                                                        partitionMessages.add(brokerMsg)
                                                    } else {
                                                        logger.warning("Kafka producer write to topic '$topic' with key '$msgTopic' rejected: Not allowed by stream configuration or ACL permissions.")
                                                        partitionError = 29 // TopicAuthorizationFailedException
                                                    }
                                                }
                                            }
                                        }
                                    }
                                } else {
                                    logger.warning("Unsupported Kafka compression codec in RecordBatch: $compression")
                                    partitionError = 76 // UNSUPPORTED_COMPRESSION_TYPE
                                }
                            }
                        } else {
                            // Parse Legacy MessageSet (Magic 0/1) recursively
                            parseLegacyMessageSet(topic, messageSetBytes, partitionMessages, clientId) { err ->
                                partitionError = err
                            }
                        }
                    }
                    parts.add(ProducePart(topic, partition, partitionError, partitionMessages))
                }
            }

            // Store the records, then publish them to MQTT (the orchestrator skips what was stored here)
            val storeFutures = parts.map { part ->
                if (part.error.toInt() != 0 || part.messages.isEmpty()) {
                    io.vertx.core.Future.succeededFuture<Void>()
                } else {
                    kafkaStore.enqueueForProduce(part.topic, part.messages).onComplete { ar ->
                        if (ar.failed()) {
                            logger.warning("Failed to store produced Kafka messages for topic '${part.topic}': ${ar.cause()?.message}")
                            part.error = 56 // KAFKA_STORAGE_ERROR
                        } else {
                            part.messages.forEach { KafkaProducedMessages.register(it.messageUuid) }
                            try {
                                part.messages.forEach { sessionHandler.publishMessage(it) }
                            } catch (e: Exception) {
                                logger.warning("Failed to publish produced Kafka messages to MQTT: ${e.message}")
                                part.error = -1 // UNKNOWN_SERVER_ERROR
                            }
                        }
                    }
                }
            }

            io.vertx.core.Future.join(storeFutures).onComplete { _ ->
                if (acks.toInt() == 0) {
                    discardResponse(correlationId) // acks=0: the client expects no response
                } else {
                    val responseTopics = parts.groupBy { it.topic }
                        .map { (topic, list) -> Pair(topic, list.map { Pair(it.partition, it.error) }) }
                    buildProduceResponse(apiVersion, response, responseTopics)
                    writeResponse(response)
                }
            }
        }

        private fun decompressGzip(compressed: ByteArray): ByteArray {
            return java.io.ByteArrayInputStream(compressed).use { bais ->
                java.util.zip.GZIPInputStream(bais).use { gzis ->
                    gzis.readAllBytes()
                }
            }
        }

        private fun parseLegacyMessageSet(
            topic: String,
            messageSetBytes: ByteArray,
            partitionMessages: MutableList<BrokerMessage>,
            clientId: String?,
            onError: (Short) -> Unit
        ) {
            val messageSetReader = KafkaBufferReader(Buffer.buffer(messageSetBytes))
            var partitionError: Short = 0
            
            while (messageSetReader.hasRemaining(12) && partitionError == 0.toShort()) { // offset (8) + size (4)
                val offset = messageSetReader.readLong()
                val msgSize = messageSetReader.readInt()
                if (msgSize > 0 && messageSetReader.hasRemaining(msgSize)) {
                    val msgBytes = messageSetReader.readRawBytes(msgSize)
                    val msgReader = KafkaBufferReader(Buffer.buffer(msgBytes))
                    val crc = msgReader.readInt()
                    val magicVal = msgReader.readByte()
                    val attributes = msgReader.readByte()
                    if (magicVal == 1.toByte()) {
                        val timestamp = msgReader.readLong()
                    }
                    
                    val compression = attributes.toInt() and 0x03
                    if (compression == 1) { // GZIP
                        val keyBytes = msgReader.readBytes()
                        val valueBytes = msgReader.readBytes()
                        if (valueBytes != null) {
                            val decompressedBytes = try {
                                decompressGzip(valueBytes)
                            } catch (e: Exception) {
                                logger.severe("Failed to decompress nested GZIP MessageSet: ${e.message}")
                                partitionError = -1
                                null
                            }
                            if (decompressedBytes != null) {
                                parseLegacyMessageSet(topic, decompressedBytes, partitionMessages, clientId, onError)
                            }
                        }
                    } else if (compression == 0) {
                        val keyBytes = msgReader.readBytes()
                        val valueBytes = msgReader.readBytes()
                        if (valueBytes != null) {
                            val msgTopic = if (keyBytes != null) String(keyBytes, StandardCharsets.UTF_8) else topic
                            val authenticatedUser = username ?: "Anonymous"
                            val canPublish = !userManager.isUserManagementEnabled() || userManager.canPublish(authenticatedUser, msgTopic)
                            if (isWriteAllowed(topic, msgTopic) && canPublish) {
                                val brokerMsg = BrokerMessage(
                                    messageUuid = Utils.getUuid(),
                                    messageId = 0,
                                    topicName = msgTopic,
                                    payload = valueBytes,
                                    qosLevel = 1,
                                    isRetain = false,
                                    isDup = false,
                                    isQueued = false,
                                    clientId = clientId ?: "kafka-producer"
                                )
                                partitionMessages.add(brokerMsg)
                            } else {
                                logger.warning("Kafka producer write to topic '$topic' with key '$msgTopic' rejected: Not allowed by stream configuration or ACL permissions.")
                                partitionError = 29 // TopicAuthorizationFailedException
                            }
                        }
                    } else {
                        logger.warning("Unsupported legacy compression codec: $compression")
                        partitionError = 76 // UNSUPPORTED_COMPRESSION_TYPE
                    }
                }
            }
            if (partitionError != 0.toShort()) {
                onError(partitionError)
            }
        }

        private fun buildProduceResponse(apiVersion: Short, response: KafkaBufferWriter, topics: List<Pair<String, List<Pair<Int, Short>>>>) {
            response.writeInt(topics.size)
            topics.forEach { topicPair ->
                val topic = topicPair.first
                val partitionResponses = topicPair.second
                
                response.writeString(topic)
                response.writeInt(partitionResponses.size)
                partitionResponses.forEach { (partition, errorCode) ->
                    response.writeInt(partition)
                    response.writeShort(errorCode)
                    response.writeLong(0L) // baseOffset
                    if (apiVersion.toInt() >= 2) {
                        response.writeLong(-1L) // logAppendTimeMs
                    }
                    if (apiVersion.toInt() >= 5) {
                        response.writeLong(0L) // logStartOffset
                    }
                }
            }
            if (apiVersion.toInt() >= 1) {
                response.writeInt(0) // throttleTimeMs
            }
        }

        private fun handleFetch(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val replicaId = reader.readInt()
            val maxWaitMs = reader.readInt()
            val minBytes = reader.readInt()
            
            var maxBytes = 0
            if (apiVersion.toInt() >= 3) {
                maxBytes = reader.readInt()
            }
            
            var isolationLevel: Byte = 0
            if (apiVersion.toInt() >= 4) {
                isolationLevel = reader.readByte()
            }
            
            var sessionId = 0
            var epoch = 0
            if (apiVersion.toInt() >= 7) {
                sessionId = reader.readInt()
                epoch = reader.readInt()
            }
            
            val topicCount = reader.readInt()
            val paramsList = mutableListOf<FetchPartitionParams>()

            for (i in 0 until topicCount) {
                val topic = reader.readString() ?: ""
                val partitionCount = reader.readInt()
                for (j in 0 until partitionCount) {
                    val partition = reader.readInt()
                    
                    var currentLeaderEpoch = -1
                    if (apiVersion.toInt() >= 9) {
                        currentLeaderEpoch = reader.readInt()
                    }
                    
                    val fetchOffset = reader.readLong()
                    
                    var logStartOffset = -1L
                    if (apiVersion.toInt() >= 5) {
                        logStartOffset = reader.readLong()
                    }
                    
                    val partitionMaxBytes = reader.readInt()
                    paramsList.add(FetchPartitionParams(topic, partition, fetchOffset))
                }
            }

            // Read ForgottenTopicsData if apiVersion >= 7
            if (apiVersion.toInt() >= 7) {
                val forgottenTopicsCount = reader.readInt()
                for (i in 0 until forgottenTopicsCount) {
                    val forgottenTopicName = reader.readString() ?: ""
                    val forgottenPartitionsCount = reader.readInt()
                    for (j in 0 until forgottenPartitionsCount) {
                        val forgottenPartition = reader.readInt()
                    }
                }
            }

            fun executeDbFetch(): io.vertx.core.Future<List<FetchPartitionResult>> {
                val fetchFutures = mutableListOf<io.vertx.core.Future<FetchPartitionResult>>()
                paramsList.forEach { params ->
                    val topic = params.topic
                    val partition = params.partition
                    val fetchOffset = params.fetchOffset

                    val promise = Promise.promise<FetchPartitionResult>()
                    val authenticatedUser = username ?: "Anonymous"
                    // The ACL is checked against the topic filter of the stream, not the Kafka topic name
                    val streamFilters = activeStreams.filter { it.streamName == topic }.map { it.topicFilter }
                    val canSubscribe = !userManager.isUserManagementEnabled() ||
                        (if (streamFilters.isEmpty()) userManager.canSubscribe(authenticatedUser, topic)
                         else streamFilters.any { userManager.canSubscribe(authenticatedUser, it) })

                    if (partition != 0) {
                        // UNKNOWN_TOPIC_OR_PARTITION (only partition 0 exists)
                        promise.complete(FetchPartitionResult(topic, partition, -1L, emptyList(), 3))
                    } else if (canSubscribe) {
                        val watermarkFuture = kafkaStore.getLatestOffset(topic)
                        val recordsFuture = kafkaStore.fetch(topic, fetchOffset, 100)

                        io.vertx.core.Future.all(watermarkFuture, recordsFuture).onComplete { ar ->
                            if (ar.succeeded()) {
                                val maxOffset = watermarkFuture.result() + 1 // high watermark = next offset
                                val records = recordsFuture.result()
                                promise.complete(FetchPartitionResult(topic, partition, maxOffset, records))
                            } else {
                                promise.complete(FetchPartitionResult(topic, partition, 0L, emptyList()))
                            }
                        }
                    } else {
                        logger.warning("Kafka consumer read from topic '$topic' rejected: Not authorized by ACL.")
                        promise.complete(FetchPartitionResult(topic, partition, 0L, emptyList()))
                    }

                    fetchFutures.add(promise.future())
                }

                return io.vertx.core.Future.all(fetchFutures).map {
                    fetchFutures.map { it.result() }
                }
            }

            fun writeFetchResponse(results: List<FetchPartitionResult>) {
                // Write throttleTimeMs if apiVersion >= 1
                if (apiVersion.toInt() >= 1) {
                    response.writeInt(0) // throttleTimeMs = 0
                }
                
                // Write sessionId/errorCode if apiVersion >= 7
                if (apiVersion.toInt() >= 7) {
                    response.writeShort(0) // errorCode = 0
                    response.writeInt(0) // sessionId = 0
                }

                val useV1 = apiVersion.toInt() >= 2

                val byTopic = results.groupBy { it.topic }
                response.writeInt(byTopic.size)
                byTopic.forEach { (topicName, topicResults) ->
                response.writeString(topicName)
                response.writeInt(topicResults.size)
                topicResults.forEach { result ->
                    response.writeInt(result.partition)
                    response.writeShort(result.error)
                    response.writeLong(result.highWatermark) // High watermark offset

                    if (apiVersion.toInt() >= 4) {
                        response.writeLong(result.highWatermark) // lastStableOffset = highWatermark
                    }
                    if (apiVersion.toInt() >= 5) {
                        response.writeLong(0L) // logStartOffset = 0
                    }
                    if (apiVersion.toInt() >= 4) {
                        response.writeInt(0) // abortedTransactions array length = 0
                    }

                    // Serialize MessageSet V0 (Fetch v0-v1) or MessageSet V1 (Fetch v2+, KIP-32)
                    val messageSetWriter = KafkaBufferWriter()
                    result.records.forEach { (offset, message) ->
                        // Offset: INT64
                        messageSetWriter.writeLong(offset)

                        // Message Size: INT32
                        val payloadBytes = message.payload
                        val payloadSize = payloadBytes.size
                        val keyBytes = message.topicName.toByteArray(StandardCharsets.UTF_8)
                        val keyLen = keyBytes.size
                        val msgSize = 4 + 1 + 1 + (if (useV1) 8 else 0) + (4 + keyLen) + (4 + payloadSize) // crc (4) + magic (1) + attr (1) + [timestamp (8)] + keyLen (4) + key + valLen (4) + payload
                        messageSetWriter.writeInt(msgSize)

                        // Calculate CRC32 of: Magic + Attributes + [Timestamp] + KeyLength + Key + ValueLength + Payload
                        val magic = if (useV1) 1.toByte() else 0.toByte()
                        val attr = if (useV1) 0x08.toByte() else 0.toByte() // 0x08 = LogAppendTime (broker arrival timestamp)
                        val crcBuffer = KafkaBufferWriter()
                        crcBuffer.writeByte(magic)
                        crcBuffer.writeByte(attr)
                        if (useV1) {
                            crcBuffer.writeLong(message.time.toEpochMilli())
                        }
                        crcBuffer.writeInt(keyLen)
                        crcBuffer.writeRawBytes(keyBytes)
                        crcBuffer.writeInt(payloadSize)
                        crcBuffer.writeRawBytes(payloadBytes)

                        val bodyBytes = crcBuffer.toBuffer().bytes
                        val crcCalculator = CRC32()
                        crcCalculator.update(bodyBytes)
                        val crcVal = crcCalculator.value.toInt()

                        // Write CRC32 + message body
                        messageSetWriter.writeInt(crcVal)
                        messageSetWriter.writeRawBytes(bodyBytes)
                    }

                    val serializedBytes = messageSetWriter.toBuffer()
                    response.writeInt(serializedBytes.length()) // Record set size
                    response.writeRawBytes(serializedBytes.bytes) // MessageSet payload
                }
                }
                writeResponse(response)
            }

            executeDbFetch().onComplete { ar ->
                if (ar.failed()) {
                    val dummyResults = paramsList.map { params ->
                        FetchPartitionResult(params.topic, params.partition, 0L, emptyList())
                    }
                    writeFetchResponse(dummyResults)
                    return@onComplete
                }

                val initialResults = ar.result()
                val hasData = initialResults.any { it.records.isNotEmpty() }

                if (hasData || maxWaitMs <= 0) {
                    writeFetchResponse(initialResults)
                } else {
                    var completed = false
                    val consumers = mutableListOf<io.vertx.core.eventbus.MessageConsumer<Long>>()
                    var timerId: Long? = null

                    val replyOnce = { finalResults: List<FetchPartitionResult> ->
                        if (!completed) {
                            completed = true
                            timerId?.let { vertx.cancelTimer(it) }
                            consumers.forEach { it.unregister() }
                            writeFetchResponse(finalResults)
                        }
                    }

                    timerId = vertx.setTimer(maxWaitMs.toLong()) {
                        replyOnce(initialResults)
                    }

                    val uniqueTopics = paramsList.map { it.topic }.distinct()
                    uniqueTopics.forEach { topic ->
                        val consumer = vertx.eventBus().consumer<Long>("kafka.stream.updated.$topic") { _ ->
                            executeDbFetch().onComplete { fetchAr ->
                                if (fetchAr.succeeded()) {
                                    val freshResults = fetchAr.result()
                                    val hasFreshData = freshResults.any { it.records.isNotEmpty() }
                                    if (hasFreshData) {
                                        replyOnce(freshResults)
                                    }
                                }
                            }
                        }
                        consumers.add(consumer)
                    }
                }
            }
        }


        private fun writeResponse(payload: KafkaBufferWriter) {
            val responseBytes = payload.toBuffer()
            val completeResponse = Buffer.buffer()
            completeResponse.appendInt(responseBytes.length()) // 4-byte size prefix
            completeResponse.appendBuffer(responseBytes)

            val correlationId = responseBytes.getInt(0)

            synchronized(pendingResponseQueue) {
                val pending = pendingResponseQueue.find { it.correlationId == correlationId }
                if (pending != null) {
                    pending.responseBuffer = completeResponse
                    pending.isCompleted = true
                } else {
                    socket.write(completeResponse)
                    return
                }

                flushCompletedResponses()
            }
        }

        // Must be called while holding the pendingResponseQueue lock
        private fun flushCompletedResponses() {
            while (pendingResponseQueue.isNotEmpty()) {
                val head = pendingResponseQueue.first()
                if (head.isCompleted) {
                    val buf = head.responseBuffer
                    if (buf != null) {
                        socket.write(buf)
                    }
                    pendingResponseQueue.removeFirst()
                } else {
                    break
                }
            }
        }

        /** No response is sent for this request (Produce with acks=0). */
        private fun discardResponse(correlationId: Int) {
            synchronized(pendingResponseQueue) {
                pendingResponseQueue.removeIf { it.correlationId == correlationId }
                flushCompletedResponses()
            }
        }

        private fun close() {
            if (!closed) {
                closed = true
                socket.close()
                synchronized(pendingResponseQueue) {
                    pendingResponseQueue.clear()
                }
            }
        }

        private fun cleanup() {
            close()
        }

        private fun handleSaslHandshake(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val mechanism = reader.readString()
            logger.fine { "SaslHandshake: mechanism=$mechanism, version=$apiVersion" }

            if (mechanism != "PLAIN") {
                logger.warning("Unsupported SASL mechanism requested: $mechanism")
                response.writeShort(33) // UNSUPPORTED_SASL_MECHANISM
            } else {
                saslHandshakeReceived = true
                saslHandshakeVersion = apiVersion.toInt()
                authenticated = false // Reset authenticated since they initiated a SASL handshake
                response.writeShort(0) // No error (0)
            }
            response.writeInt(1) // Number of enabled mechanisms
            response.writeString("PLAIN")

            writeResponse(response)
        }

        private fun writeSaslAuthenticateResponse(apiVersion: Short, response: KafkaBufferWriter, errorCode: Short, errorMessage: String?) {
            response.writeShort(errorCode)
            response.writeString(errorMessage)
            response.writeBytes(ByteArray(0))
            if (apiVersion.toInt() >= 1) {
                response.writeLong(0L) // session_lifetime_ms
            }
            writeResponse(response)
        }

        private fun handleSaslAuthenticate(apiVersion: Short, reader: KafkaBufferReader, response: KafkaBufferWriter) {
            val saslAuthBytes = reader.readBytes()
            if (saslAuthBytes == null) {
                logger.warning("SaslAuthenticate: Empty auth token received")
                writeSaslAuthenticateResponse(apiVersion, response, 58, "Empty auth token") // SASL_AUTHENTICATION_FAILED
                close()
                return
            }

            val credentials = parsePlainToken(saslAuthBytes)
            if (credentials == null) {
                logger.warning("SaslAuthenticate: Failed to parse plain token")
                writeSaslAuthenticateResponse(apiVersion, response, 58, "Failed to parse plain token")
                close()
                return
            }

            val (usernameVal, password) = credentials

            if (!userManager.isUserManagementEnabled()) {
                logger.info("Kafka SASL PLAIN client authenticated successfully (user: $usernameVal, user-management disabled)")
                username = usernameVal
                authenticated = true
                writeSaslAuthenticateResponse(apiVersion, response, 0, null)
                processInput() // Resume processing
                return
            }

            authenticating = true

            userManager.authenticate(usernameVal, password).onComplete { ar ->
                authenticating = false
                if (closed) return@onComplete

                if (ar.succeeded() && ar.result() != null) {
                    logger.info("Kafka SASL PLAIN client authenticated successfully as user: $usernameVal")
                    username = usernameVal
                    authenticated = true
                    writeSaslAuthenticateResponse(apiVersion, response, 0, null)
                    processInput() // Resume processing
                } else {
                    logger.warning("Kafka SASL PLAIN authentication failed for user: $usernameVal")
                    writeSaslAuthenticateResponse(apiVersion, response, 58, "Authentication failed")
                    close() // Close connection on auth failure
                }
            }
        }

        private fun handleRawSaslPlainToken(packet: Buffer) {
            val credentials = parsePlainToken(packet.bytes)
            if (credentials == null) {
                logger.warning("Raw SASL PLAIN: Failed to parse plain token")
                close()
                return
            }

            val (usernameVal, password) = credentials

            if (!userManager.isUserManagementEnabled()) {
                logger.info("Kafka raw SASL PLAIN client authenticated successfully (user: $usernameVal, user-management disabled)")
                username = usernameVal
                authenticated = true
                
                // Reply with 4-byte length prefix of 0 (success)
                val successBuffer = Buffer.buffer()
                successBuffer.appendInt(0)
                socket.write(successBuffer)
                processInput() // Resume processing
                return
            }

            authenticating = true

            userManager.authenticate(usernameVal, password).onComplete { ar ->
                authenticating = false
                if (closed) return@onComplete

                if (ar.succeeded() && ar.result() != null) {
                    logger.info("Kafka raw SASL PLAIN client authenticated successfully as user: $usernameVal")
                    username = usernameVal
                    authenticated = true
                    
                    // Reply with 4-byte length prefix of 0 (success)
                    val successBuffer = Buffer.buffer()
                    successBuffer.appendInt(0)
                    socket.write(successBuffer)
                } else {
                    logger.warning("Kafka raw SASL PLAIN authentication failed for user: $usernameVal")
                    close()
                }

                if (authenticated) {
                    processInput() // Resume processing
                }
            }
        }

        private fun parsePlainToken(bytes: ByteArray): Pair<String, String>? {
            try {
                var i = 0
                // Skip authId (find first null byte)
                while (i < bytes.size && bytes[i] != 0.toByte()) {
                    i++
                }
                if (i >= bytes.size) return null
                i++ // skip the null byte
                
                // Read username
                val usernameStart = i
                while (i < bytes.size && bytes[i] != 0.toByte()) {
                    i++
                }
                if (i >= bytes.size) return null
                val usernameVal = String(bytes, usernameStart, i - usernameStart, StandardCharsets.UTF_8)
                i++ // skip the null byte
                
                // Read password
                val passwordStart = i
                val password = String(bytes, passwordStart, bytes.size - passwordStart, StandardCharsets.UTF_8)
                return Pair(usernameVal, password)
            } catch (e: Exception) {
                logger.warning("Error parsing SASL PLAIN token: ${e.message}")
                return null
            }
        }
    }

    // Helper classes for binary parsing and serialization
    private class KafkaBufferReader(private val buffer: Buffer) {
        private var position = 0

        fun readByte(): Byte {
            val valByte = buffer.getByte(position)
            position += 1
            return valByte
        }

        fun readShort(): Short {
            val valShort = buffer.getShort(position)
            position += 2
            return valShort
        }

        fun readInt(): Int {
            val valInt = buffer.getInt(position)
            position += 4
            return valInt
        }

        fun readLong(): Long {
            val valLong = buffer.getLong(position)
            position += 8
            return valLong
        }

        fun readString(): String? {
            val length = readShort()
            if (length.toInt() == -1) return null
            val stringBytes = buffer.getBytes(position, position + length)
            position += length
            return String(stringBytes, StandardCharsets.UTF_8)
        }

        fun readBytes(): ByteArray? {
            val length = readInt()
            if (length == -1) return null
            val bytes = buffer.getBytes(position, position + length)
            position += length
            return bytes
        }

        fun readRawBytes(length: Int): ByteArray {
            val bytes = buffer.getBytes(position, position + length)
            position += length
            return bytes
        }

        fun hasRemaining(size: Int = 1): Boolean {
            return position + size <= buffer.length()
        }

        fun readVarint(): Int {
            var value = 0
            var i = 0
            while (true) {
                val b = readByte().toInt()
                value = value or ((b and 0x7F) shl i)
                if ((b and 0x80) == 0) {
                    break
                }
                i += 7
            }
            return (value ushr 1) xor -(value and 1)
        }

        fun readVarlong(): Long {
            var value = 0L
            var i = 0
            while (true) {
                val b = readByte().toLong()
                value = value or ((b and 0x7FL) shl i)
                if ((b and 0x80L) == 0L) {
                    break
                }
                i += 7
            }
            return (value ushr 1) xor -(value and 1L)
        }
    }

    private class KafkaBufferWriter {
        private val buffer = Buffer.buffer()

        fun writeByte(value: Byte) {
            buffer.appendByte(value)
        }

        fun writeShort(value: Short) {
            buffer.appendShort(value)
        }

        fun writeInt(value: Int) {
            buffer.appendInt(value)
        }

        fun writeLong(value: Long) {
            buffer.appendLong(value)
        }

        fun writeString(value: String?) {
            if (value == null) {
                writeShort(-1)
            } else {
                val bytes = value.toByteArray(StandardCharsets.UTF_8)
                writeShort(bytes.size.toShort())
                buffer.appendBytes(bytes)
            }
        }

        fun writeBytes(value: ByteArray?) {
            if (value == null) {
                writeInt(-1)
            } else {
                writeInt(value.size)
                buffer.appendBytes(value)
            }
        }

        fun writeRawBytes(bytes: ByteArray) {
            buffer.appendBytes(bytes)
        }

        fun toBuffer(): Buffer {
            return buffer
        }
    }
}

private class ProducePart(
    val topic: String,
    val partition: Int,
    @Volatile var error: Short,
    val messages: List<BrokerMessage>
)

private class ListOffsetsEntry(
    val topic: String,
    val partition: Int,
    val error: Short,
    val future: io.vertx.core.Future<Long>
)

private class OffsetCommitEntry(
    val topic: String,
    val partition: Int,
    val error: Short,
    val future: io.vertx.core.Future<Void>
)

private class FetchPartitionResult(
    val topic: String,
    val partition: Int,
    val highWatermark: Long,
    val records: List<Pair<Long, BrokerMessage>>,
    val error: Short = 0
)

data class KafkaStreamConfig(
    val streamName: String,
    val topicFilter: String,
    val allowWrite: Boolean
)

data class ResourceRequest(
    val type: Byte,
    val name: String,
    val configNames: List<String>
)

data class ConfigEntry(
    val name: String,
    val value: String,
    val readOnly: Boolean,
    val isDefault: Boolean,
    val isSensitive: Boolean,
    val configSource: Byte
)

private class PendingResponse(val correlationId: Int) {
    @Volatile var responseBuffer: Buffer? = null
    @Volatile var isCompleted = false
}

private data class FetchPartitionParams(
    val topic: String,
    val partition: Int,
    val fetchOffset: Long
)

