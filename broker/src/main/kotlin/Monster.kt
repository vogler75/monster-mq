package at.rocworks

import at.rocworks.bus.IMessageBus
import at.rocworks.bus.MessageBusKafka
import at.rocworks.bus.MessageBusVertx
import at.rocworks.bus.MessageBusZenoh
import at.rocworks.data.BrokerMessage
import at.rocworks.data.BrokerMessageCodec
import at.rocworks.data.BulkClientMessage
import at.rocworks.data.BulkClientMessageCodec
import at.rocworks.data.BulkNodeMessage
import at.rocworks.data.BulkNodeMessageCodec
import at.rocworks.data.MqttSubscription
import at.rocworks.data.MqttSubscriptionCodec
import at.rocworks.extensions.graphql.GraphQLServer
import at.rocworks.extensions.McpServer
import at.rocworks.extensions.PrometheusServer
import at.rocworks.extensions.I3xServer
import at.rocworks.extensions.RedisServer
import at.rocworks.handlers.*
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.ArchiveHandler
import at.rocworks.stores.*
import at.rocworks.stores.cratedb.MessageStoreCrateDB
import at.rocworks.stores.mongodb.MessageStoreMongoDB
import at.rocworks.stores.mongodb.MongoClientPool
import at.rocworks.stores.mongodb.QueueStoreMongoDB
import at.rocworks.stores.mongodb.SessionStoreMongoDB
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.MessageStorePostgres
import at.rocworks.stores.postgres.QueueStorePostgres
import at.rocworks.stores.postgres.SessionStorePostgres
import at.rocworks.stores.sqlite.MessageStoreSQLite
import at.rocworks.stores.sqlite.QueueStoreSQLite
import at.rocworks.stores.sqlite.SessionStoreSQLite
import at.rocworks.stores.memory.QueueStoreMemory
import at.rocworks.stores.sqlite.SQLiteDatabasePath
import at.rocworks.stores.sqlite.SQLiteVerticle
import io.vertx.config.ConfigRetriever
import io.vertx.config.ConfigRetrieverOptions
import io.vertx.config.ConfigStoreOptions
import io.vertx.core.*
// VertxInternal removed in Vert.x 5 - using alternative approaches
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager
import com.hazelcast.config.Config
import com.hazelcast.config.XmlConfigBuilder
import at.rocworks.devices.opcua.OpcUaExtension
import at.rocworks.devices.opcuaserver.OpcUaServerExtension
import at.rocworks.devices.kafkaserver.KafkaServerExtension
import at.rocworks.devices.mqttclient.MqttClientExtension
import at.rocworks.devices.kafkaclient.KafkaClientExtension
import at.rocworks.devices.winccoa.WinCCOaExtension
import at.rocworks.devices.winccua.WinCCUaExtension
import at.rocworks.devices.i3xclient.I3xClientExtension
import at.rocworks.extensions.Oa4jBridge
import at.rocworks.devices.plc4x.Plc4xExtension
import at.rocworks.devices.neo4j.Neo4jExtension
import at.rocworks.devices.sparkplugb.SparkplugBDecoderExtension
import at.rocworks.flowengine.FlowEngineExtension
import at.rocworks.logging.SysLogHandler
import at.rocworks.logging.SyslogVerticle
import handlers.MetricsHandler
import java.io.File
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.system.exitProcess

fun main(args: Array<String>) {
    // GraalVM 21 on Windows can stall during GC with the Vert.x DNS resolver.
    // Select the system resolver before Vert.x starts, respecting explicit overrides.
    if (System.getProperty("org.graalvm.nativeimage.imagecode") == "runtime" &&
        System.getProperty("os.name").startsWith("Windows") &&
        System.getProperty("vertx.disableDnsResolver") == null
    ) {
        System.setProperty("vertx.disableDnsResolver", "true")
    }
    System.setProperty("polyglot.engine.WarnInterpreterOnly", "false")
    Monster(args)
}

class Monster(args: Array<String>) {
    private val logger: Logger = Utils.getLogger(this::class.java)

    private val isClustered = args.find { it == "-cluster" || it == "--cluster" } != null

    private val configFile: String
    private var configJson: JsonObject = JsonObject()
    private val archiveConfigsFile: String?
    private val archiveConfigsMergeFile: String?
    private val deviceConfigsFile: String?
    private val deviceConfigsMergeFile: String?
    private val dashboardPathArg: String?
    var archiveHandler: ArchiveHandler? = null

    // Cluster manager reference for Vert.x 5 compatibility
    private var clusterManager: HazelcastClusterManager? = null
    private var nodeName: String = ""

    private var vertx: Vertx? = null
    private var sessionHandler: SessionHandler? = null
    private var messageBus: IMessageBus? = null
    private var peerLinkManager: at.rocworks.peerlink.PeerLinkManager? = null
    private var retainedStore: IMessageStore? = null
    private var flowEngineExtension: FlowEngineExtension? = null
    private var scriptExtension: at.rocworks.devices.script.ScriptExtension? = null
    private var hmiSyncService: at.rocworks.handlers.HmiSyncService? = null

    private val postgresConfig = object {
        var url: String = ""
        var user: String = ""
        var pass: String = ""
        var schema: String? = null
    }

    private val crateDbConfig = object {
        var url: String = ""
        var user: String = ""
        var pass: String = ""
    }

    private val mongoDbConfig = object {
        var url: String = ""
        var database: String = ""
        var readTimeoutMs: Long = 60000
    }
    private val sqliteConfig = object {
        var path: String = ""
        var enableWAL: Boolean = true
    }

    companion object {
        private var singleton: Monster? = null
        private var sqliteVerticleDeploymentId: String? = null
        private val logger = Utils.getLogger(this::class.java)

        private fun getInstance(): Monster = if (singleton==null) throw Exception("Monster instance is not initialized.") else singleton!!

        /**
         * Get store type with DefaultStoreType fallback support
         */
        @JvmStatic
        fun getStoreTypeWithDefault(configJson: JsonObject, storeTypeKey: String, defaultFallback: String): String {
            val explicitType = configJson.getString(storeTypeKey)
            if (explicitType != null) {
                return explicitType
            }

            val defaultStoreType = configJson.getString("DefaultStoreType")
            if (defaultStoreType != null) {
                return defaultStoreType
            }

            return defaultFallback
        }

        // Convenience functions for specific store types
        @JvmStatic
        fun getSessionStoreType(configJson: JsonObject): String = getStoreTypeWithDefault(configJson, "SessionStoreType", "SQLITE")

        @JvmStatic
        fun getRetainedStoreType(configJson: JsonObject): String = getStoreTypeWithDefault(configJson, "RetainedStoreType", "SQLITE")

        @JvmStatic
        fun getConfigStoreType(configJson: JsonObject): String {
            val type = getStoreTypeWithDefault(configJson, "ConfigStoreType", "SQLITE")
            if (type == "CRATEDB") {
                logger.severe("Unsupported ConfigStoreType 'CRATEDB'. CrateDB is not supported for config storage due to eventual consistency. Use POSTGRES, MONGODB, or SQLITE.")
                exitProcess(1)
            }
            return type
        }

        @JvmStatic
        fun getStoreType(configJson: JsonObject): String = getStoreTypeWithDefault(configJson, "StoreType", "SQLITE")

        @JvmStatic
        fun getHmiPath(configJson: JsonObject): String? {
            return configJson.getJsonObject("HMI")?.getString("Path")?.takeIf { it.isNotBlank() }
        }

        @JvmStatic
        fun getQueueStoreType(configJson: JsonObject): String {
            // If QueueStoreType is explicitly set, use it
            val explicit = configJson.getString("QueueStoreType")
            if (explicit != null) return explicit

            val defaultStoreType = configJson.getString("DefaultStoreType")
            if (defaultStoreType != null) return defaultStoreType

            val sessionStoreType = configJson.getString("SessionStoreType")
            if (sessionStoreType != null && sessionStoreType != "MEMORY") return sessionStoreType

            return "SQLITE"
        }

        /** The settings that select MonsterDB for a store. Archive groups are checked when they start. */
        internal fun storesInMonsterDB(config: JsonObject): List<String> {
            // A section without entries is null
            val metrics = config.getJsonObject("Metrics") ?: JsonObject()
            val metricsType = metrics.getString("StoreType") ?: config.getJsonObject("MetricsStore")?.getString("Type") ?: getStoreType(config)
            return listOfNotNull(
                "SessionStoreType" to getSessionStoreType(config),
                "QueueStoreType" to getQueueStoreType(config),
                "RetainedStoreType" to getRetainedStoreType(config),
                "ConfigStoreType" to getStoreTypeWithDefault(config, "ConfigStoreType", "SQLITE"),
                "UserManagement.StoreType" to (config.getJsonObject("UserManagement")?.getString("StoreType") ?: getStoreType(config)),
                ("Metrics.StoreType" to metricsType).takeIf { metrics.getBoolean("Enabled", true) }
            ).filter { it.second.equals("MONSTERDB", ignoreCase = true) }.map { it.first }
        }

        fun isClustered() = getInstance().isClustered

        fun getClusterNodeId(vertx: Vertx): String {
            val instance = getInstance()
            return if (instance.isClustered && instance.clusterManager is HazelcastClusterManager) {
                // Use custom node name if available, fallback to member attribute or UUID
                val localMember = instance.clusterManager!!.hazelcastInstance.cluster.localMember
                localMember.getAttribute("nodeName") ?: instance.nodeName.ifEmpty { localMember.uuid.toString() }
            } else "local"
        }

        fun getClusterNodeIds(vertx: Vertx): List<String> {
            val instance = getInstance()
            return if (instance.isClustered && instance.clusterManager is HazelcastClusterManager) {
                val cluster = instance.clusterManager!!.hazelcastInstance.cluster
                val localUuid = cluster.localMember.uuid
                cluster.members.map { member ->
                    // The local node must resolve exactly like getClusterNodeId - otherwise node
                    // scoped event bus addresses (metrics, session details, ...) do not match.
                    if (member.uuid == localUuid) getClusterNodeId(vertx)
                    else member.getAttribute("nodeName") ?: member.uuid.toString()
                }
            } else listOf(getClusterNodeId(vertx))
        }

        fun getClusterManager(): HazelcastClusterManager? {
            return getInstance().clusterManager
        }

        // Cache of enabled features for all nodes in the cluster
        private val nodeEnabledFeatures: MutableMap<String, Set<String>> = java.util.concurrent.ConcurrentHashMap()

        // Feature flags — populated at startup from config, read by GraphQL resolvers
        @Volatile
        private var enabledFeatures: Set<String> = emptySet()

        fun getEnabledFeatures(): Set<String> = enabledFeatures

        fun isFeatureEnabled(feature: String): Boolean = enabledFeatures.contains(feature)

        internal fun configuredFeatures(config: JsonObject): Set<String> {
            val features = config.getJsonObject("Features", JsonObject())
            return Features.all.filter { features.getBoolean(it, it != Features.VirtualTopicTrees) }.toSet() // VirtualTopicTrees is opt-in
        }

        internal fun createMessageBus(config: JsonObject): IMessageBus {
            val zenoh = config.getJsonObject("Zenoh", JsonObject())
            // Read from the configuration, because the bus is created before the enabled features are published
            val zenohFeature = Features.Zenoh in configuredFeatures(config)
            val zenohEnabled = zenoh.getBoolean("Enabled", false) && zenohFeature
            if (zenoh.getBoolean("Enabled", false) && !zenohFeature) {
                logger.warning("Zenoh.Enabled is ignored, because the feature Zenoh is disabled")
            }

            val kafka = config.getJsonObject("Kafka", JsonObject())
            val kafkaBus = kafka.getJsonObject("Bus", JsonObject())
            val kafkaBusEnabled = kafkaBus.getBoolean("Enabled", false)

            require(!(zenohEnabled && kafkaBusEnabled)) { "Both Kafka bus and Zenoh federation cannot be enabled simultaneously." }

            return when {
                zenohEnabled -> {
                    val brokerId = config.getString("NodeName")?.takeIf { it.isNotBlank() }
                        ?: try {
                            java.net.InetAddress.getLocalHost().hostName
                        } catch (_: Exception) {
                            "node-${java.util.UUID.randomUUID()}"
                        }
                    MessageBusZenoh(brokerId, zenoh)
                }
                kafkaBusEnabled -> MessageBusKafka(
                    kafka.getString("Servers", ""), kafkaBus.getString("Topic", "monster"), kafka.getJsonObject("Config")
                )
                else -> MessageBusVertx()
            }
        }

        private fun publishEnabledFeatures(vertx: Vertx, features: Set<String>): Future<String> {
            enabledFeatures = features
            val nodeId = getClusterNodeId(vertx)
            nodeEnabledFeatures[nodeId] = features

            val instance = getInstance()
            if (instance.isClustered && instance.clusterManager is HazelcastClusterManager) {
                return vertx.executeBlocking(java.util.concurrent.Callable<String> {
                    try {
                        val map = instance.clusterManager!!.hazelcastInstance
                            .getMap<String, Set<String>>("monster.enabledFeatures")
                        map[nodeId] = features

                        // Update local cache from the Hazelcast map
                        nodeEnabledFeatures.putAll(map)

                        // Register entry listener to keep nodeEnabledFeatures in sync
                        map.addEntryListener(object : com.hazelcast.core.EntryListener<String, Set<String>> {
                            override fun entryAdded(event: com.hazelcast.core.EntryEvent<String, Set<String>>) {
                                event.key?.let { k -> event.value?.let { v -> nodeEnabledFeatures[k] = v } }
                            }
                            override fun entryUpdated(event: com.hazelcast.core.EntryEvent<String, Set<String>>) {
                                event.key?.let { k -> event.value?.let { v -> nodeEnabledFeatures[k] = v } }
                            }
                            override fun entryRemoved(event: com.hazelcast.core.EntryEvent<String, Set<String>>) {
                                event.key?.let { k -> nodeEnabledFeatures.remove(k) }
                            }
                            override fun entryEvicted(event: com.hazelcast.core.EntryEvent<String, Set<String>>) {
                                event.key?.let { k -> nodeEnabledFeatures.remove(k) }
                            }
                            override fun entryExpired(event: com.hazelcast.core.EntryEvent<String, Set<String>>) {
                                event.key?.let { k -> nodeEnabledFeatures.remove(k) }
                            }
                            override fun mapCleared(event: com.hazelcast.map.MapEvent) {
                                nodeEnabledFeatures.clear()
                            }
                            override fun mapEvicted(event: com.hazelcast.map.MapEvent) {
                                nodeEnabledFeatures.clear()
                            }
                        }, true)

                        // Check for mismatches with other nodes
                        map.entries.forEach { (otherId, otherFeatures) ->
                            if (otherId != nodeId && otherFeatures != features) {
                                logger.warning(
                                    "Feature flag mismatch detected! " +
                                    "This node ($nodeId): $features / " +
                                    "Node $otherId: $otherFeatures. " +
                                    "All cluster nodes must have identical Features config."
                                )
                            }
                        }
                    } catch (e: Exception) {
                        logger.severe("Failed to publish enabled features to Hazelcast: ${e.message}")
                    }
                    ""
                })
            }
            return Future.succeededFuture("")
        }

        fun getEnabledFeaturesForNode(nodeId: String): Set<String> {
            return nodeEnabledFeatures[nodeId] ?: enabledFeatures
        }

        fun getSessionHandler(): SessionHandler? {
            return singleton?.sessionHandler
        }

        fun getPeerLinkManager(): at.rocworks.peerlink.PeerLinkManager? {
            return singleton?.peerLinkManager
        }

        fun getFlowEngineExtension(): FlowEngineExtension? {
            return singleton?.flowEngineExtension
        }

        fun getScriptExtension(): at.rocworks.devices.script.ScriptExtension? {
            return singleton?.scriptExtension
        }

        fun getArchiveHandler(): ArchiveHandler? {
            return singleton?.archiveHandler
        }

        fun getRetainedStore(): IMessageStore? {
            return singleton?.retainedStore
        }

        fun getHmiSyncService(): at.rocworks.handlers.HmiSyncService? {
            return singleton?.hmiSyncService
        }

        fun getVertx(): Vertx? {
            return singleton?.vertx
        }

        fun getConfig(): JsonObject {
            return singleton?.configJson ?: JsonObject()
        }

        @Volatile
        private var allowRootWildcardSubscriptionFlag: Boolean = true
        @JvmStatic
        fun allowRootWildcardSubscription(): Boolean = allowRootWildcardSubscriptionFlag

        @Volatile
        private var aclCheckOnSubscriptionFlag: Boolean = true
        @JvmStatic
        fun aclCheckOnSubscription(): Boolean = aclCheckOnSubscriptionFlag

        @Volatile
        private var maxPublishRate: Int = 0
        @JvmStatic
        fun getMaxPublishRate(): Int = maxPublishRate

        @Volatile
        private var maxSubscribeRate: Int = 0
        @JvmStatic
        fun getMaxSubscribeRate(): Int = maxSubscribeRate

        @Volatile
        private var workerPoolSize: Int? = null
        @JvmStatic
        fun getWorkerPoolSize(): Int? = workerPoolSize

        @Volatile
        private var subscriptionQueueSize: Int = 50_000
        @JvmStatic
        fun getSubscriptionQueueSize(): Int = subscriptionQueueSize

        @Volatile
        private var messageQueueSize: Int = 100_000
        @JvmStatic
        fun getMessageQueueSize(): Int = messageQueueSize

        @Volatile
        private var acknowledgeAfterWrite: Boolean = true
        @JvmStatic
        fun isAcknowledgeAfterWrite(): Boolean = acknowledgeAfterWrite

        @Volatile
        private var databaseBatchSize: Int = 4000
        @JvmStatic
        fun getDatabaseBatchSize(): Int = databaseBatchSize

        @Volatile
        private var messageCacheSize: Int = 4000
        @JvmStatic
        fun getMessageCacheSize(): Int = messageCacheSize

        @Volatile
        private var bulkMessagingEnabled: Boolean = true
        @JvmStatic
        fun isBulkMessagingEnabled(): Boolean = bulkMessagingEnabled

        @Volatile
        private var bulkMessagingTimeoutMs: Long = 100L
        @JvmStatic
        fun getBulkMessagingTimeoutMs(): Long = bulkMessagingTimeoutMs

        @Volatile
        private var bulkMessagingBulkSize: Int = 1000
        @JvmStatic
        fun getBulkMessagingBulkSize(): Int = bulkMessagingBulkSize

        @Volatile
        private var publishBulkProcessingEnabled: Boolean = false
        @JvmStatic
        fun isPublishBulkProcessingEnabled(): Boolean = publishBulkProcessingEnabled

        @Volatile
        private var publishBulkTimeoutMs: Long = 50L
        @JvmStatic
        fun getPublishBulkTimeoutMs(): Long = publishBulkTimeoutMs

        @Volatile
        private var publishBulkSize: Int = 1000
        @JvmStatic
        fun getPublishBulkSize(): Int = publishBulkSize

        @Volatile
        private var publishWorkerThreads: Int = 4
        @JvmStatic
        fun getPublishWorkerThreads(): Int = publishWorkerThreads

        @Volatile
        private var maxInFlightMessages: Int = 10_000
        @JvmStatic
        fun getMaxInFlightMessages(): Int = maxInFlightMessages

        @Volatile
        private var maxQueuedMessages: Int = 100_000
        @JvmStatic
        fun getMaxQueuedMessages(): Int = maxQueuedMessages

        @Volatile
        private var maxQueuedQoS0Messages: Int = 10_000
        @JvmStatic
        fun getMaxQueuedQoS0Messages(): Int = maxQueuedQoS0Messages

        @Volatile
        private var qos0DropOldest: Boolean = true
        @JvmStatic
        fun isQoS0DropOldest(): Boolean = qos0DropOldest

        @Volatile
        private var serverReceiveMaximum: Int = 100
        @JvmStatic
        fun getServerReceiveMaximum(): Int = serverReceiveMaximum

        // MqttTcpServer.MaxMessageSizeKb in bytes, announced as Maximum Packet Size in the MQTT 5 CONNACK
        @Volatile
        private var maxMessageSizeBytes: Int = 512 * 1024
        @JvmStatic
        fun getMaxMessageSize(): Int = maxMessageSizeBytes

        private fun ensureSQLiteVerticleDeployed(vertx: Vertx): Future<String> {
            return if (sqliteVerticleDeploymentId == null) {
                val promise = Promise.promise<String>()
                // Pass SQLite configuration to the verticle
                val sqliteVerticleConfig = JsonObject().put("EnableWAL", singleton?.sqliteConfig?.enableWAL ?: true)
                val deploymentOptions = DeploymentOptions()
                    .setConfig(sqliteVerticleConfig)
                    .setThreadingModel(ThreadingModel.WORKER)
                vertx.deployVerticle(SQLiteVerticle(), deploymentOptions).onComplete { result ->
                    if (result.succeeded()) {
                        sqliteVerticleDeploymentId = result.result()
                        logger.fine("SQLiteVerticle deployed as singleton with ID: ${sqliteVerticleDeploymentId}")
                        promise.complete(result.result())
                    } else {
                        logger.severe("Failed to deploy SQLiteVerticle: ${result.cause()?.message}")
                        promise.fail(result.cause())
                    }
                }
                promise.future()
            } else {
                logger.finer("SQLiteVerticle already deployed with ID: $sqliteVerticleDeploymentId")
                Future.succeededFuture(sqliteVerticleDeploymentId)
            }
        }

    }

    init {
        Utils.getArgIndex(args, listOf("-log", "--log")).let {
            if (it != -1) {
                if (it + 1 >= args.size) {
                    println("ERROR: -log argument requires a value (e.g. INFO, FINE, FINEST)")
                    exitProcess(1)
                }
                try {
                    Const.DEBUG_LEVEL = Level.parse(args[it + 1])
                } catch (e: IllegalArgumentException) {
                    println("ERROR: Invalid log level '${args[it + 1]}'")
                    exitProcess(1)
                }
            }
        }

        // Check if we're running under JManager (MonsterOA)
        if (MonsterOA.getInstance() == null) {
            Utils.initLogging()
        }
        Const.DEBUG_LEVEL?.let { logger.level = it }

        logger.fine("Monster: Starting with ${args.size} arguments ["+args.joinToString("][")+"]")

        // Check for help argument first
        if (args.contains("-help") || args.contains("--help") || args.contains("-h")) {
            printHelp()
            exitProcess(0)
        }

        if (singleton==null) singleton = this
        else throw Exception("Monster instance is already initialized.")

        // Config file
        val configFileIndex = Utils.getArgIndex(args, listOf("-config", "--config"))
        configFile = if (configFileIndex != -1 && configFileIndex + 1 < args.size) {
            args[configFileIndex + 1]
        } else {
            System.getenv("GATEWAY_CONFIG") ?: "config.yaml"
        }

        // Archive configs file (optional) - full sync: import from file, delete orphans
        val archiveConfigsIndex = Utils.getArgIndex(args, listOf("-archiveConfigs", "--archiveConfigs"))
        archiveConfigsFile = if (archiveConfigsIndex != -1 && archiveConfigsIndex + 1 < args.size) {
            args[archiveConfigsIndex + 1]
        } else {
            null
        }

        // Archive configs merge file (optional) - merge: import/update from file, keep existing
        val archiveConfigsMergeIndex = Utils.getArgIndex(args, listOf("-archiveConfigsMerge", "--archiveConfigsMerge"))
        archiveConfigsMergeFile = if (archiveConfigsMergeIndex != -1 && archiveConfigsMergeIndex + 1 < args.size) {
            args[archiveConfigsMergeIndex + 1]
        } else {
            null
        }

        // Validate that both import modes aren't specified simultaneously
        if (archiveConfigsFile != null && archiveConfigsMergeFile != null) {
            println("ERROR: -archiveConfigs and -archiveConfigsMerge cannot be used together")
            exitProcess(1)
        }

        // Device configs file (optional) - full sync: import from file, delete orphans
        val deviceConfigsIndex = Utils.getArgIndex(args, listOf("-deviceConfigs", "--deviceConfigs"))
        deviceConfigsFile = if (deviceConfigsIndex != -1 && deviceConfigsIndex + 1 < args.size) {
            args[deviceConfigsIndex + 1]
        } else {
            null
        }

        // Device configs merge file (optional) - merge: import/update from file, keep existing
        val deviceConfigsMergeIndex = Utils.getArgIndex(args, listOf("-deviceConfigsMerge", "--deviceConfigsMerge"))
        deviceConfigsMergeFile = if (deviceConfigsMergeIndex != -1 && deviceConfigsMergeIndex + 1 < args.size) {
            args[deviceConfigsMergeIndex + 1]
        } else {
            null
        }

        // Validate that both device import modes aren't specified simultaneously
        if (deviceConfigsFile != null && deviceConfigsMergeFile != null) {
            println("ERROR: -deviceConfigs and -deviceConfigsMerge cannot be used together")
            exitProcess(1)
        }

        // Worker pool size (optional)
        Utils.getArgIndex(args, listOf("-workerPoolSize", "--workerPoolSize")).let {
            if (it != -1 && it + 1 < args.size) {
                try {
                    workerPoolSize = args[it + 1].toInt()
                } catch (e: NumberFormatException) {
                    println("ERROR: -workerPoolSize argument must be an integer")
                    exitProcess(1)
                }
            }
        }

        // Dashboard path (optional) - serve dashboard from filesystem
        val dashboardPathIndex = Utils.getArgIndex(args, listOf("-dashboardPath", "--dashboardPath"))
        dashboardPathArg = if (dashboardPathIndex != -1 && dashboardPathIndex + 1 < args.size) {
            args[dashboardPathIndex + 1]
        } else {
            null
        }

        logger.fine("Cluster: ${isClustered()}")

        val builder = Vertx.builder()
        val vertxOptions = VertxOptions()
            .setMaxWorkerExecuteTime(5 * 60 * 1_000_000_000L) // 5 min — LLM calls with tool loops can be long
        // Apply worker pool size if specified via command line
        getWorkerPoolSize()?.let { poolSize ->
            vertxOptions.setWorkerPoolSize(poolSize)
            logger.fine("Vertx worker thread pool size set to $poolSize (via -workerPoolSize argument)")
        }

        if (isClustered) {
            val hostAddress = try {
                java.net.InetAddress.getLocalHost().hostAddress
            } catch (e: Exception) {
                logger.warning("Failed to get local host address, defaulting to localhost: ${e.message}")
                "localhost"
            }
            logger.info("Configuring Vert.x Event Bus cluster host to: $hostAddress")
            val eventBusOptions = io.vertx.core.eventbus.EventBusOptions()
                .setHost(hostAddress)
                .setClusterPublicHost(hostAddress)
            vertxOptions.setEventBusOptions(eventBusOptions)
        }

        builder.with(vertxOptions)

        if (isClustered())
            clusterSetup(builder)
        else
            localSetup(builder)
    }

    private fun loadDeviceConfigs(vertx: Vertx, store: at.rocworks.stores.IDeviceConfigStore, file: String, fullSync: Boolean) {
        val mode = if (fullSync) "full sync" else "merge"
        logger.fine("Loading device configurations from: $file (mode: $mode)")

        vertx.fileSystem().readFile(file).onComplete { readResult ->
            if (readResult.failed()) {
                logger.severe("Failed to read device config file $file: ${readResult.cause()?.message}")
                return@onComplete
            }

            try {
                val jsonArray = JsonArray(readResult.result().toString())
                if (jsonArray.isEmpty) {
                    logger.warning("No device configurations found in $file")
                    return@onComplete
                }

                // Convert JsonArray to List<Map> and force enabled=false for safety
                val configs = jsonArray.filterIsInstance<JsonObject>().map { obj ->
                    val map = obj.map.toMutableMap()
                    map["enabled"] = false
                    map
                }

                val importedNames = configs.mapNotNull { it["name"] as? String }.toSet()

                store.importConfigs(configs).onComplete { importResult ->
                    if (importResult.succeeded()) {
                        val result = importResult.result()
                        logger.fine("Imported ${result.imported} device configs from $file (failed: ${result.failed})")
                        if (result.errors.isNotEmpty()) {
                            result.errors.forEach { logger.warning("Device import error: $it") }
                        }

                        if (fullSync) {
                            deleteOrphanDeviceConfigs(store, importedNames)
                        }
                    } else {
                        logger.severe("Failed to import device configs from $file: ${importResult.cause()?.message}")
                    }
                }
            } catch (e: Exception) {
                logger.severe("Failed to parse JSON from $file: ${e.message}")
            }
        }
    }

    private fun deleteOrphanDeviceConfigs(store: at.rocworks.stores.IDeviceConfigStore, importedNames: Set<String>) {
        store.getAllDevices().onComplete { getAllResult ->
            if (getAllResult.succeeded()) {
                val orphanNames = getAllResult.result()
                    .map { it.name }
                    .filter { it !in importedNames }

                if (orphanNames.isEmpty()) return@onComplete

                orphanNames.forEach { name ->
                    store.deleteDevice(name).onComplete { deleteResult ->
                        if (deleteResult.succeeded() && deleteResult.result()) {
                            logger.fine("Deleted orphan device config [$name] (full sync)")
                        } else {
                            logger.warning("Failed to delete orphan device config [$name]")
                        }
                    }
                }
                logger.fine("Full sync cleanup: deleting ${orphanNames.size} orphan device configs: $orphanNames")
            } else {
                logger.warning("Failed to get all devices for orphan cleanup: ${getAllResult.cause()?.message}")
            }
        }
    }

    private fun printHelp() {
        println("""
MonsterMQ - High-Performance MQTT Broker
Usage: java -classpath target/classes:target/dependencies/* at.rocworks.MonsterKt [OPTIONS]

OPTIONS:
  -help, --help, -h     Show this help message and exit
  
  -config <file>        Configuration file path (default: config.yaml)
                        Environment: GATEWAY_CONFIG

  -archiveConfigs <file> Load ArchiveGroups from a JSON file (full sync)
                        Imports all groups from file, deletes groups not in file
                        If ConfigStoreType is NONE: loads into memory

  -archiveConfigsMerge <file>
                        Load ArchiveGroups from a JSON file (merge)
                        Imports/updates groups from file, keeps existing groups
                        If ConfigStoreType is NONE: loads into memory
                        Cannot be used together with -archiveConfigs

  -deviceConfigs <file> Load device configurations from a JSON file (full sync)
                        Imports all devices from file, deletes devices not in file
                        Requires ConfigStoreType to be set (not NONE)
                        Imported devices are disabled by default

  -deviceConfigsMerge <file>
                        Load device configurations from a JSON file (merge)
                        Imports/updates devices from file, keeps existing devices
                        Requires ConfigStoreType to be set (not NONE)
                        Imported devices are disabled by default
                        Cannot be used together with -deviceConfigs

  -cluster              Enable Hazelcast clustering mode for multi-node deployment

  -log <level>          Override logger levels from the command line
                        Only applied when this argument is passed
                        Example levels: INFO, FINE, FINER, FINEST, ALL

  -workerPoolSize <num> Vert.x worker thread pool size
                        Default: 2×CPU count (e.g., 16 on 8-core machine)
                        Increase for high-concurrency scenarios

  -dashboardPath <path> Serve dashboard from a filesystem directory
                        Overrides Dashboard.Path in config.yaml
                        Useful for development with live dashboard builds

EXAMPLES:
  # Start with default configuration
  java -classpath target/classes:target/dependencies/* at.rocworks.MonsterKt

  # Start with custom config file
  java -classpath target/classes:target/dependencies/* at.rocworks.MonsterKt -config myconfig.yaml

  # Start with custom worker thread pool size for high load
  java -classpath target/classes:target/dependencies/* at.rocworks.MonsterKt -workerPoolSize 64

  # Start with temporary debug logging from the command line
  java -classpath target/classes:target/dependencies/* at.rocworks.MonsterKt -log FINEST

  # Start with SQLite configuration and a custom worker pool size
  java -classpath target/classes:target/dependencies/* at.rocworks.MonsterKt -config config-sqlite.yaml -workerPoolSize 128

FEATURES:
  • MQTT 3.1.1 Protocol Support with QoS 0, 1, 2
  • Multi-Database Support: PostgreSQL, SQLite, CrateDB, MongoDB
  • WebSocket Support (WS/WSS) for web applications
  • Hazelcast Clustering for horizontal scaling
  • Model Context Protocol (MCP) Server for AI integration
  • SparkplugB Extension for Industrial IoT
  • Persistent Sessions and Message Queuing

CONFIGURATION:
  Configuration is done via YAML file. See config.yaml for examples.
  Schema validation available at: broker/yaml-json-schema.json

MORE INFO:
  Documentation: README.md
  Source: https://github.com/rocworks/monstermq
  License: Apache License 2.0
        """.trimIndent())
    }

    private fun getConfigRetriever(vertx: Vertx): ConfigRetriever {
        logger.fine("Monster config file: $configFile")
        return ConfigRetriever.create(
            vertx,
            ConfigRetrieverOptions()
                .setScanPeriod(0) // Disable config file scanning to avoid file system errors during shutdown
                .addStore(
                    ConfigStoreOptions()
                        .setType("file")
                        .setFormat("yaml")
                        .setConfig(JsonObject().put("path", configFile))
                )
        )
    }

    private fun getConfigAndStart(vertx: Vertx) {
        getConfigRetriever(vertx).config.onComplete { it ->
            if (it.succeeded()) {
                this.configJson = it.result()

                if (this.nodeName.isEmpty()) {
                    this.nodeName = configJson.getString("NodeName",
                        try {
                            java.net.InetAddress.getLocalHost().hostName
                        } catch (e: Exception) {
                            "node-${Utils.getUuid().take(8)}"
                        }
                    )
                }

                configJson.getJsonObject("Postgres", JsonObject()).let { pg ->
                    postgresConfig.url = pg.getString("Url", "jdbc:postgresql://localhost:5432/postgres")
                    postgresConfig.user = pg.getString("User", "system")
                    postgresConfig.pass = pg.getString("Pass", "manager")
                    postgresConfig.schema = pg.getString("Schema")
                }
                configJson.getJsonObject("CrateDB", JsonObject()).let { crate ->
                    crateDbConfig.url = crate.getString("Url", "jdbc:postgresql://localhost:5432/doc")
                    crateDbConfig.user = crate.getString("User", "crate")
                    crateDbConfig.pass = crate.getString("Pass", "")
                }
                configJson.getJsonObject("MongoDB", JsonObject()).let { mongo ->
                    mongoDbConfig.url = mongo.getString("Url", "mongodb://localhost:27017")
                    mongoDbConfig.database = mongo.getString("Database", "monster")
                    mongoDbConfig.readTimeoutMs = mongo.getLong("ReadTimeoutMs", 60000L)
                    MongoClientPool.defaultReadTimeoutMs = mongoDbConfig.readTimeoutMs
                }
                configJson.getJsonObject("SQLite", JsonObject()).let { sqlite ->
                    sqliteConfig.path = sqlite.getString("Path", Const.SQLITE_DEFAULT_PATH)
                    sqliteConfig.enableWAL = sqlite.getBoolean("EnableWAL", true)
                }

                val monsterDbStores = storesInMonsterDB(configJson)
                if (monsterDbStores.isNotEmpty()) MonsterDB.configError(configJson.getJsonObject("MonsterDB"))?.let {
                    logger.severe("$it. MONSTERDB is configured for: ${monsterDbStores.joinToString(", ")}")
                    exitProcess(1)
                }

                // Validate SQLite directory if SQLite is used for any store
                validateSQLiteDirectory(configJson)

                // Read AllowRootWildcardSubscription once at startup (default true)
                allowRootWildcardSubscriptionFlag = try {
                    configJson.getBoolean("AllowRootWildcardSubscription", true)
                } catch (e: Exception) {
                    logger.warning("Config: AllowRootWildcardSubscription read failed: ${e.message}")
                    true
                }
                logger.fine("Config: AllowRootWildcardSubscription=$allowRootWildcardSubscriptionFlag")

                // Read AclCheckOnSubscription from UserManagement (default true = check at subscribe time)
                aclCheckOnSubscriptionFlag = try {
                    configJson.getJsonObject("UserManagement", JsonObject())
                        .getBoolean("AclCheckOnSubscription", true)
                } catch (e: Exception) {
                    logger.warning("Config: AclCheckOnSubscription read failed: ${e.message}")
                    true
                }
                logger.fine("Config: AclCheckOnSubscription=$aclCheckOnSubscriptionFlag")

                // Read rate limiting configuration (default 0 = unlimited)
                maxPublishRate = try {
                    configJson.getInteger("MaxPublishRate", 0)
                } catch (e: Exception) {
                    logger.warning("Config: MaxPublishRate read failed: ${e.message}")
                    0
                }
                logger.fine("Config: MaxPublishRate=$maxPublishRate msg/s" + if (maxPublishRate == 0) " (unlimited)" else "")

                maxSubscribeRate = try {
                    configJson.getInteger("MaxSubscribeRate", 0)
                } catch (e: Exception) {
                    logger.warning("Config: MaxSubscribeRate read failed: ${e.message}")
                    0
                }
                logger.fine("Config: MaxSubscribeRate=$maxSubscribeRate msg/s" + if (maxSubscribeRate == 0) " (unlimited)" else "")

                // Read queue size configuration (default: 0 means unbounded)
                configJson.getJsonObject("Queues", JsonObject()).let { queuesConfig ->
                    subscriptionQueueSize = try {
                        queuesConfig.getInteger("SubscriptionQueueSize", 0)
                    } catch (e: Exception) {
                        logger.warning("Config: Queues.SubscriptionQueueSize read failed: ${e.message}")
                        0
                    }
                    messageQueueSize = try {
                        queuesConfig.getInteger("MessageQueueSize", 0)
                    } catch (e: Exception) {
                        logger.warning("Config: Queues.MessageQueueSize read failed: ${e.message}")
                        0
                    }
                    acknowledgeAfterWrite = try {
                        queuesConfig.getBoolean("AcknowledgeAfterWrite", true)
                    } catch (e: Exception) {
                        logger.warning("Config: Queues.AcknowledgeAfterWrite read failed: ${e.message}")
                        true
                    }
                    databaseBatchSize = try {
                        queuesConfig.getInteger("DatabaseBatchSize", 4000)
                    } catch (e: Exception) {
                        logger.warning("Config: Queues.DatabaseBatchSize read failed: ${e.message}")
                        4000
                    }
                    messageCacheSize = try {
                        queuesConfig.getInteger("MessageCacheSize", 4000)
                    } catch (e: Exception) {
                        logger.warning("Config: Queues.MessageCacheSize read failed: ${e.message}")
                        4000
                    }
                }
                logger.fine("Config: Queue sizes - Subscription=$subscriptionQueueSize, Message=$messageQueueSize, DatabaseBatchSize=$databaseBatchSize, MessageCacheSize=$messageCacheSize, AcknowledgeAfterWrite=$acknowledgeAfterWrite")

                // Read bulk messaging configuration
                configJson.getJsonObject("BulkMessaging", JsonObject()).let { bulkConfig ->
                    bulkMessagingEnabled = try {
                        bulkConfig.getBoolean("Enabled", true)
                    } catch (e: Exception) {
                        logger.warning("Config: BulkMessaging.Enabled read failed: ${e.message}")
                        true
                    }
                    bulkMessagingTimeoutMs = try {
                        bulkConfig.getLong("TimeoutMS", 100L)
                    } catch (e: Exception) {
                        logger.warning("Config: BulkMessaging.TimeoutMS read failed: ${e.message}")
                        100L
                    }
                    bulkMessagingBulkSize = try {
                        bulkConfig.getInteger("BulkSize", 1000)
                    } catch (e: Exception) {
                        logger.warning("Config: BulkMessaging.BulkSize read failed: ${e.message}")
                        1000
                    }
                }
                if (bulkMessagingEnabled) {
                    logger.fine("Config: BulkMessaging enabled - TimeoutMS=$bulkMessagingTimeoutMs, BulkSize=$bulkMessagingBulkSize")
                } else {
                    logger.fine("Config: BulkMessaging disabled")
                }

                // Read publish bulk processing configuration
                configJson.getJsonObject("BulkProcessing", JsonObject()).let { bulkProcConfig ->
                    publishBulkProcessingEnabled = try {
                        bulkProcConfig.getBoolean("Enabled", false)
                    } catch (e: Exception) {
                        logger.warning("Config: BulkProcessing.Enabled read failed: ${e.message}")
                        false
                    }
                    publishBulkTimeoutMs = try {
                        bulkProcConfig.getLong("TimeoutMS", 50L)
                    } catch (e: Exception) {
                        logger.warning("Config: BulkProcessing.TimeoutMS read failed: ${e.message}")
                        50L
                    }
                    publishBulkSize = try {
                        bulkProcConfig.getInteger("BulkSize", 1000)
                    } catch (e: Exception) {
                        logger.warning("Config: BulkProcessing.BulkSize read failed: ${e.message}")
                        1000
                    }
                    publishWorkerThreads = try {
                        bulkProcConfig.getInteger("WorkerThreads", 4)
                    } catch (e: Exception) {
                        logger.warning("Config: BulkProcessing.WorkerThreads read failed: ${e.message}")
                        4
                    }
                }
                if (publishBulkProcessingEnabled) {
                    logger.fine("Config: BulkProcessing enabled - TimeoutMS=$publishBulkTimeoutMs, BulkSize=$publishBulkSize, Workers=$publishWorkerThreads")
                } else {
                    logger.fine("Config: BulkProcessing disabled")
                }

                startMonster(vertx)
            } else {
                logger.severe("Config loading failed: ${it.cause()}")
            }
        }
    }


    private fun loadConfigSync() {
        try {
            val configFileObj = java.io.File(configFile)
            if (configFileObj.exists()) {
                val yamlContent = configFileObj.readText()
                // Simple YAML to JSON conversion for basic properties
                val lines = yamlContent.split('\n')
                val jsonObj = JsonObject()

                lines.forEach { line ->
                    val trimmed = line.trim()
                    if (trimmed.isNotEmpty() && !trimmed.startsWith("#") && trimmed.contains(":")) {
                        val parts = trimmed.split(":", limit = 2)
                        if (parts.size == 2) {
                            val key = parts[0].trim()
                            val value = parts[1].trim().removePrefix("\"").removeSuffix("\"")
                            when {
                                value.equals("true", ignoreCase = true) -> jsonObj.put(key, true)
                                value.equals("false", ignoreCase = true) -> jsonObj.put(key, false)
                                value.toIntOrNull() != null -> jsonObj.put(key, value.toInt())
                                else -> jsonObj.put(key, value)
                            }
                        }
                    }
                }

                this.configJson = jsonObj
                logger.fine("Config loaded synchronously for cluster setup")
            }
        } catch (e: Exception) {
            logger.warning("Failed to load config synchronously: ${e.message}")
            this.configJson = JsonObject()
        }
    }

    private fun localSetup(builder: VertxBuilder) {
        val vertx = builder.build()
        this.vertx = vertx
        getConfigAndStart(vertx)
    }

    private fun clusterSetup(builder: VertxBuilder) {
        // Load config synchronously for cluster setup
        loadConfigSync()

        // Get node name from config, fallback to hostname
        this.nodeName = configJson.getString("NodeName",
            try {
                java.net.InetAddress.getLocalHost().hostName
            } catch (e: Exception) {
                "node-${System.currentTimeMillis()}"
            }
        )

        // Load Hazelcast config from HAZELCAST_CONFIG env var, or use defaults
        val hazelcastConfigFile = System.getenv("HAZELCAST_CONFIG")
        val hazelcastConfig = if (hazelcastConfigFile != null) {
            val configFile = java.io.File(hazelcastConfigFile)
            if (configFile.exists()) {
                logger.info("Loading Hazelcast config from: $hazelcastConfigFile")
                java.io.FileInputStream(configFile).use { XmlConfigBuilder(it).build() }
            } else {
                logger.warning("Hazelcast config file not found: $hazelcastConfigFile, using default")
                Config()
            }
        } else {
            Config()
        }

        hazelcastConfig.clusterName = "MonsterMQ"
        hazelcastConfig.memberAttributeConfig.setAttribute("nodeName", this.nodeName)
        hazelcastConfig.instanceName = this.nodeName

        // Configure TCP-IP discovery from HAZELCAST_MEMBERS env var
        val members = System.getenv("HAZELCAST_MEMBERS")
        if (members != null && members.isNotEmpty()) {
            logger.info("Configuring TCP-IP discovery with members: $members")
            val joinConfig = hazelcastConfig.networkConfig.join
            joinConfig.multicastConfig.isEnabled = false
            joinConfig.tcpIpConfig.isEnabled = true
            members.split(",").map { it.trim() }.filter { it.isNotEmpty() }.forEach { member ->
                joinConfig.tcpIpConfig.addMember(member)
            }
        }

        this.clusterManager = HazelcastClusterManager(hazelcastConfig)

        logger.fine("Cluster setup with node name: ${this.nodeName}")

        builder.withClusterManager(this.clusterManager)
        builder.buildClustered().onComplete { res: AsyncResult<Vertx?> ->
            if (res.succeeded() && res.result() != null) {
                val vertx = res.result()!!
                this.vertx = vertx
                getConfigAndStart(vertx)
            } else {
                logger.severe("Vertx building failed: ${res.cause()}")
            }
        }
    }

    private fun startMonster(vertx: Vertx) {
        // Surface failures thrown inside startup callbacks instead of letting Vert.x swallow them
        vertx.exceptionHandler { e -> logger.log(Level.SEVERE, "Unhandled exception: ${e.message ?: e.javaClass.name}", e) }
        val useTcp = configJson.getInteger("TCP", 1883)
        val useWs = configJson.getInteger("WS", 0)

        val useNats = configJson.getInteger("NATS", 0)

        val useTcpSsl = configJson.getInteger("TCPS", 0)
        val useWsSsl = configJson.getInteger("WSS", 0)

        // Load SSL configuration
        val sslConfig = configJson.getJsonObject("SSL", JsonObject())
        val keyStorePath = sslConfig.getString("KeyStorePath", "server-keystore.jks")
        val keyStorePassword = sslConfig.getString("KeyStorePassword", "password")
        val keyStoreType = sslConfig.getString("KeyStoreType", "JKS")
        val keyPath = sslConfig.getString("KeyPath", "")

        // Optional mutual TLS (client certificate verification) for the MQTTS (TCPS) listener.
        // Defaults preserve prior behavior exactly: ClientAuth "NONE" means no trust store is applied.
        val clientAuth = sslConfig.getString("ClientAuth", "NONE")
        val trustStorePath = sslConfig.getString("TrustStorePath", "")
        val trustStorePassword = sslConfig.getString("TrustStorePassword", "")
        val trustStoreType = sslConfig.getString("TrustStoreType", "JKS")
        // Use the verified client certificate's Common Name as the authenticated
        // identity, skipping passwords.
        val useIdentityAsUsername = sslConfig.getBoolean("UseIdentityAsUsername", false)
        // Create a user account automatically for a certificate Common Name that has none yet.
        val autoCreateUser = sslConfig.getBoolean("AutoCreateUser", false)

        // Optional independent certificate for the WSS listener. Falls back to the SSL settings
        // above when not set, so existing single-certificate configs are unaffected.
        val wssSslConfig = sslConfig.getJsonObject("WSS", JsonObject())
        val wssKeyStorePath = wssSslConfig.getString("KeyStorePath", keyStorePath)
        val wssKeyStorePassword = wssSslConfig.getString("KeyStorePassword", keyStorePassword)
        val wssKeyStoreType = wssSslConfig.getString("KeyStoreType", keyStoreType)
        val wssKeyPath = wssSslConfig.getString("KeyPath", keyPath)

        // Load TCP server configuration
        val tcpServerConfig = configJson.getJsonObject("MqttTcpServer", JsonObject())
        val maxMessageSize = tcpServerConfig.getInteger("MaxMessageSizeKb", 512) * 1024
        maxMessageSizeBytes = maxMessageSize
        val tcpNoDelay = tcpServerConfig.getBoolean("NoDelay", true)
        val receiveBufferSize = tcpServerConfig.getInteger("ReceiveBufferSizeKb", 512) * 1024
        val sendBufferSize = tcpServerConfig.getInteger("SendBufferSizeKb", 512) * 1024
        val mqttServerInstances = tcpServerConfig.getInteger("Instances", Runtime.getRuntime().availableProcessors()).coerceAtLeast(1)

        val queuedMessagesEnabled = configJson.getBoolean("QueuedMessagesEnabled", true)

        maxInFlightMessages = try {
            tcpServerConfig.getInteger("MaxInFlightMessages", 10_000)
        } catch (e: Exception) {
            logger.warning("Config: MqttTcpServer.MaxInFlightMessages read failed: ${e.message}")
            10_000
        }

        maxQueuedMessages = try {
            tcpServerConfig.getInteger("MaxQueuedMessages", 100_000)
        } catch (e: Exception) {
            logger.warning("Config: MqttTcpServer.MaxQueuedMessages read failed: ${e.message}")
            100_000
        }

        maxQueuedQoS0Messages = try {
            tcpServerConfig.getInteger("MaxQueuedQoS0Messages", 10_000)
        } catch (e: Exception) {
            logger.warning("Config: MqttTcpServer.MaxQueuedQoS0Messages read failed: ${e.message}")
            10_000
        }

        qos0DropOldest = when (val policy = tcpServerConfig.getString("QoS0OverflowPolicy", "DROP_OLDEST").uppercase()) {
            "DROP_OLDEST" -> true
            "DROP_NEWEST" -> false
            else -> {
                logger.warning("Config: MqttTcpServer.QoS0OverflowPolicy [$policy] unknown, using DROP_OLDEST")
                true
            }
        }

        val backpressureConfig = configJson.getJsonObject("Backpressure", JsonObject())
        at.rocworks.handlers.Backpressure.start(
            vertx,
            backpressureConfig.getBoolean("Enabled", true),
            backpressureConfig.getLong("MaxEventLoopLagMs", 500L),
            backpressureConfig.getLong("MaxPauseMs", 1000L)
        )

        serverReceiveMaximum = try {
            tcpServerConfig.getInteger("ServerReceiveMaximum", 100)
        } catch (e: Exception) {
            logger.warning("Config: MqttTcpServer.ServerReceiveMaximum read failed: ${e.message}")
            100
        }

        logger.fine("TCP [$useTcp] WS [$useWs] TCPS [$useTcpSsl] WSS [$useWsSsl] NATS [$useNats] QME [$queuedMessagesEnabled]")
        logger.fine("TCP Server Config: MaxMessageSize [${maxMessageSize / 1024}KB] NoDelay [$tcpNoDelay] ReceiveBufferSize [${receiveBufferSize / 1024}KB] SendBufferSize [${sendBufferSize / 1024}KB] MaxInFlightMessages [$maxInFlightMessages] MaxQueuedMessages [$maxQueuedMessages] MaxQueuedQoS0Messages [$maxQueuedQoS0Messages] QoS0DropOldest [$qos0DropOldest] ServerReceiveMaximum [$serverReceiveMaximum]")

        val retainedStoreType = MessageStoreType.valueOf(Monster.getRetainedStoreType(configJson))
        logger.fine("RetainedMessageStoreType [${retainedStoreType}]")

        vertx.eventBus().registerDefaultCodec(BrokerMessage::class.java, BrokerMessageCodec())
        vertx.eventBus().registerDefaultCodec(MqttSubscription::class.java, MqttSubscriptionCodec())
        vertx.eventBus().registerDefaultCodec(BulkClientMessage::class.java, BulkClientMessageCodec())
        vertx.eventBus().registerDefaultCodec(BulkNodeMessage::class.java, BulkNodeMessageCodec())

        // Always, because any store can use SQLite, also an archive group that is added later.
        // It does not open a file before a store needs it.
        ensureSQLiteVerticleDeployed(vertx).compose {
            getSessionStore(vertx)
        }.compose { sessionStore ->
            getQueueStore(vertx).map { queueStore -> Pair(sessionStore, queueStore) }
        }.onSuccess { (sessionStore, queueStore) ->
            // Message bus
            val (messageBus, messageBusReady) = getMessageBus(vertx)
            Runtime.getRuntime().addShutdownHook(Thread {
                // PeerLink first, because the bus also gets messages from it
                try { singleton?.peerLinkManager?.stop() } finally { messageBus.close() }
            })

            // Retained messages
            val (retainedStore, retainedReady) = getMessageStore(vertx, "RetainedMessages", retainedStoreType)
            this.retainedStore = retainedStore

            // Archive groups
            val archiveHandler = ArchiveHandler(vertx, configJson, archiveConfigsFile, archiveConfigsMergeFile, isClustered)
            val archiveGroupsFuture = archiveHandler.initialize()

            // Wait for all stores to be ready
            Future.all(listOf(archiveGroupsFuture, retainedReady, messageBusReady)).onFailure { it ->
                logger.severe("Initialization of bus or archive groups failed: ${it.message}")
                exitProcess(-1)
            }.onComplete {
                logger.fine("Initialization of bus and archive groups completed.")
                val archiveGroups = archiveGroupsFuture.result()

                // Populate in-memory last value stores with existing retained messages from persistent storage
                archiveGroups.forEach { group ->
                    group.populateFromRetainedStore(retainedStore)
                }

                // Message handler
                val messageHandler = MessageHandler(retainedStore!!, archiveGroups)

                // Session handler
                val sessionHandler = SessionHandler(sessionStore, queueStore, messageBus, messageHandler, queuedMessagesEnabled)

                // Store ArchiveHandler, SessionHandler, and MessageBus for later access
                singleton?.let { instance ->
                    instance.archiveHandler = archiveHandler
                    archiveHandler.setMessageHandler(messageHandler)
                    instance.sessionHandler = sessionHandler
                    instance.messageBus = messageBus
                }

                // PeerLink
                val peerLinkJson = configJson.getJsonObject("PeerLink")
                if (peerLinkJson != null) {
                    try {
                        val peerLinkConfig = at.rocworks.peerlink.config.PeerLinkConfigParser.parse(peerLinkJson)
                        if (peerLinkConfig.enabled) {
                            if (isClustered()) {
                                logger.severe("PeerLink cannot be enabled together with clustering (-cluster); startup aborted")
                                kotlin.system.exitProcess(1)
                            }
                            val kafkaObj = configJson.getValue("Kafka") as? JsonObject
                            val kafkaBus = kafkaObj?.getValue("MessageBus") as? JsonObject
                            if (kafkaBus?.getBoolean("Enabled", false) == true) {
                                logger.severe("PeerLink cannot be enabled together with the Kafka message bus; startup aborted")
                                kotlin.system.exitProcess(1)
                            }

                            val topNodeId = configJson.getString("NodeId", "")
                            val hostname = try { java.net.InetAddress.getLocalHost().hostName } catch (_: Exception) { "" }
                            val (nodeId, origin) = when {
                                topNodeId.isNotEmpty() -> Pair(topNodeId, at.rocworks.peerlink.config.NodeIdOrigin.CONFIG)
                                hostname.isNotEmpty() -> Pair(hostname.split('.')[0], at.rocworks.peerlink.config.NodeIdOrigin.HOSTNAME)
                                else -> Pair("node", at.rocworks.peerlink.config.NodeIdOrigin.FALLBACK)
                            }
                            val userMgmt = (configJson.getValue("UserManagement") as? JsonObject)?.getBoolean("Enabled", false) ?: false
                            val tcpsObj = configJson.getValue("TCPS") as? JsonObject
                            val tcpsTrust = tcpsObj?.getString("TrustStorePath", "") ?: ""
                            val tcpServerConfig = configJson.getValue("MqttTcpServer") as? JsonObject
                            val tcpConfig = configJson.getValue("TCP") as? JsonObject
                            val maxMsgSize = (tcpServerConfig?.getInteger("MaxMessageSizeKb")
                                ?: tcpConfig?.getInteger("MaxMessageSizeKb")
                                ?: 512) * 1024
                            val hmiObj = configJson.getValue("HMI") as? JsonObject
                            val hmiBase = hmiObj?.getString("SyncBaseTopic", at.rocworks.peerlink.config.defaultHMISyncBaseTopic) ?: at.rocworks.peerlink.config.defaultHMISyncBaseTopic

                            val env = at.rocworks.peerlink.config.PeerLinkEnv(
                                nodeID = nodeId,
                                nodeIDOrigin = origin,
                                hostname = hostname,
                                userMgmt = userMgmt,
                                retainedStore = if (retainedStoreType == at.rocworks.stores.MessageStoreType.MEMORY) "MEMORY" else "DB",
                                tcpsTrustStore = tcpsTrust,
                                maxMessageSize = maxMsgSize,
                                hmiBase = hmiBase
                            )

                            val setup = at.rocworks.peerlink.config.validatePeerLink(peerLinkConfig, env)
                            val plManager = at.rocworks.peerlink.PeerLinkManager(
                                config = peerLinkConfig,
                                setup = setup,
                                sessionHandler = sessionHandler,
                                messageHandler = messageHandler,
                                messageBus = messageBus
                            )
                            // The session handler starts it
                            singleton?.peerLinkManager = plManager
                        }
                    } catch (e: Throwable) {
                        // Throwable, not Exception: an Error here would otherwise be swallowed by the
                        // Vert.x callback and startup would stall silently.
                        logger.log(Level.SEVERE, "PeerLink configuration error: ${e.message ?: e.javaClass.name}", e)
                        kotlin.system.exitProcess(1)
                    }
                }

                // OPC UA Extension
                val opcUaExtension = OpcUaExtension()

                // MQTT Client Extension
                val mqttClientExtension = MqttClientExtension()

                // User management
                val userManager = at.rocworks.auth.UserManager(configJson)

                // Device Config Store for OPC UA Server Extension
                val configStoreType = getConfigStoreType(configJson)
                val virtualTopicTreesEnabled = configJson.getJsonObject("Features", JsonObject())
                    .getBoolean(Features.VirtualTopicTrees, false)
                val deviceConfigStore = if (configStoreType != "NONE") {
                    try {
                        val store = at.rocworks.stores.DeviceConfigStoreFactory.create(configStoreType, configJson, vertx)
                        // Register as shared instance so other extensions use the same one
                        at.rocworks.stores.DeviceConfigStoreFactory.setSharedInstance(store)
                        // Initialize device store asynchronously
                        store?.initialize()?.onComplete { result ->
                            if (result.failed()) {
                                logger.warning("Failed to initialize device config store: ${result.cause()?.message}")
                            } else {
                                // Start Topic Schema Policy Cache after store is ready
                                at.rocworks.schema.TopicSchemaPolicyCache(vertx, store).start()

                                if (virtualTopicTreesEnabled) {
                                    at.rocworks.virtualtrees.VirtualTopicTreeManager(vertx, store).start()
                                }

                                // Load device configs from file if specified
                                val deviceConfigFile = deviceConfigsFile ?: deviceConfigsMergeFile
                                if (deviceConfigFile != null) {
                                    val fullSync = deviceConfigsFile != null
                                    loadDeviceConfigs(vertx, store, deviceConfigFile, fullSync)
                                }
                            }
                        }
                        store
                    } catch (e: Exception) {
                        logger.warning("Failed to create device config store: ${e.message}")
                        null
                    }
                } else {
                    if (deviceConfigsFile != null || deviceConfigsMergeFile != null) {
                        logger.warning("-deviceConfigs/-deviceConfigsMerge requires ConfigStoreType to be set (not NONE)")
                    }
                    if (virtualTopicTreesEnabled) {
                        at.rocworks.virtualtrees.VirtualTopicTreeManager(vertx, null).start()
                    }
                    null
                }

                val dataCatalogEnabled = configJson.getJsonObject("Features", JsonObject())
                    .getBoolean(Features.DataCatalog, true)
                val dataCatalogStore = if (configStoreType != "NONE" && dataCatalogEnabled) {
                    try {
                        val store = at.rocworks.stores.factories.DataCatalogStoreFactory.create(configStoreType, configJson, vertx)
                        at.rocworks.stores.factories.DataCatalogStoreFactory.setSharedInstance(store)
                        store?.initialize()?.onComplete { result ->
                            if (result.failed()) {
                                logger.warning("Failed to initialize data catalog store: ${result.cause()?.message}")
                            }
                        }
                        store
                    } catch (e: Exception) {
                        logger.warning("Failed to create data catalog store: ${e.message}")
                        null
                    }
                } else null

                // OPC UA Server Extension
                val opcUaServerExtension = if (deviceConfigStore != null) {
                    OpcUaServerExtension(sessionHandler, deviceConfigStore, userManager)
                } else {
                    null
                }

                // Kafka Server Extension
                val kafkaServerExtension = if (deviceConfigStore != null) {
                    KafkaServerExtension(sessionHandler, deviceConfigStore, userManager)
                } else {
                    null
                }

                // Health handler
                val healthHandler = HealthHandler(sessionHandler)

                // MCP Server
                val mcpConfig = configJson.getJsonObject("MCP", JsonObject())
                val mcpEnabled = mcpConfig.getBoolean("Enabled", false)
                val mcpPort = mcpConfig.getInteger("Port", 3000)
                val mcpServer = if (mcpEnabled) {
                    McpServer("0.0.0.0", mcpPort, retainedStore, archiveHandler, sessionHandler, userManager, dataCatalogStore)
                } else {
                    logger.fine("MCP server is disabled in configuration")
                    null
                }

                // Prometheus-compatible metrics server (instantiated after metricsStore below)
                val prometheusConfig = configJson.getJsonObject("Prometheus", JsonObject())
                val prometheusEnabled = prometheusConfig.getBoolean("Enabled", false)
                val prometheusPort = prometheusConfig.getInteger("Port", 3001)

                // CESMII I3X API Server
                val i3xConfig = configJson.getJsonObject("I3x", JsonObject())
                val i3xEnabled = i3xConfig.getBoolean("Enabled", false)
                val i3xPort = i3xConfig.getInteger("Port", 3002)
                val i3xServer = if (i3xEnabled) {
                    val brokerName = this.nodeName.ifBlank { "monstermq" }
                    I3xServer(
                        "0.0.0.0",
                        i3xPort,
                        brokerName,
                        archiveHandler,
                        sessionHandler,
                        deviceConfigStore,
                        userManager,
                        dataCatalogStore
                    )
                } else {
                    logger.fine("I3X API server is disabled in configuration")
                    null
                }

                val redisServerConfig = configJson.getJsonObject("RedisServer", JsonObject())
                val redisServerEnabled = redisServerConfig.getBoolean("Enabled", false)
                val redisServer = if (redisServerEnabled) {
                    RedisServer(configJson, archiveHandler, sessionHandler, userManager)
                } else {
                    logger.fine("Redis protocol server is disabled in configuration")
                    null
                }

                // Metrics Collector and Store
                val metricsConfig = configJson.getJsonObject("Metrics", JsonObject())
                val metricsEnabled = metricsConfig.getBoolean("Enabled", true)

                val metricsIntervalSeconds = metricsConfig.getInteger(
                    "CollectionIntervalSeconds",
                    metricsConfig.getInteger("CollectionInterval", 10)
                )

                val (metricsStore, metricsCollector) = if (metricsEnabled) {
                    try {
                        val legacyMetricsStoreConfig = configJson.getJsonObject("MetricsStore", JsonObject())
                        val explicitMetricsStoreType = metricsConfig.getString("StoreType") ?: legacyMetricsStoreConfig.getString("Type")
                        val storeTypeStr = explicitMetricsStoreType ?: getStoreType(configJson)
                        val storeType = try {
                            MetricsStoreType.valueOf(storeTypeStr.uppercase())
                        } catch (e: IllegalArgumentException) {
                            throw IllegalArgumentException("Invalid metrics store type: $storeTypeStr. Valid types: ${MetricsStoreType.values().joinToString()}")
                        }

                        if (explicitMetricsStoreType != null &&
                            storeType !in setOf(MetricsStoreType.MEMORY, MetricsStoreType.NONE, MetricsStoreType.MONSTERDB)) {
                            val brokerStoreType = getStoreType(configJson).uppercase()
                            if (storeType.name != brokerStoreType) {
                                throw IllegalArgumentException("Metrics.StoreType $storeType must match configured broker StoreType $brokerStoreType")
                            }
                        }

                        val maxHistoryRows = metricsConfig.getInteger("MaxHistoryRows", 3600)
                        val store = MetricsStoreFactory.create(storeType, configJson, "metrics", maxHistoryRows)
                        val collectionInterval = metricsIntervalSeconds
                        val retentionHours = metricsConfig.getInteger("RetentionHours", 24)
                        logger.fine("Starting Metrics Store: ${store.getName()} (${store.getType()}) with ${collectionInterval}s collection interval, ${retentionHours}h retention, ${maxHistoryRows} max history rows")
                        val collector = MetricsHandler(sessionHandler, store, messageBus, messageHandler, collectionInterval, retentionHours)
                        store to collector
                    } catch (e: Exception) {
                        logger.warning("Failed to create metrics store: ${e.message}")
                        e.printStackTrace()
                        null to null
                    }
                } else {
                    logger.fine("Metrics collection is disabled in configuration")
                    null to null
                }

                // Prometheus Server (needs metricsStore for historical broker metrics)
                val rawQueryLimitConfig = prometheusConfig.getInteger("RawQueryLimit", 10000)
                val prometheusRawQueryLimit = if (rawQueryLimitConfig < 1) {
                    logger.warning("Prometheus RawQueryLimit must be >= 1, falling back to 10000")
                    10000
                } else rawQueryLimitConfig
                val prometheusServer = if (prometheusEnabled) {
                    PrometheusServer("0.0.0.0", prometheusPort, archiveHandler, userManager, metricsStore, prometheusRawQueryLimit, metricsIntervalSeconds)
                } else {
                    logger.fine("Prometheus server is disabled in configuration")
                    null
                }

                // GenAI Provider
                val genAiProvider = try {
                    at.rocworks.genai.GenAiProviderFactory.create(vertx, configJson).get()
                } catch (e: Exception) {
                    logger.warning("Failed to initialize GenAI provider: ${e.message}")
                    null
                }

                // Dashboard config
                val dashboardConfig = configJson.getJsonObject("Dashboard", JsonObject())
                val dashboardEnabled = dashboardConfig.getBoolean("Enabled", true)
                val dashboardPath: String? = if (dashboardEnabled) {
                    dashboardPathArg ?: dashboardConfig.getString("Path", "")
                } else null

                // GraphQL Server
                val graphQLConfig = configJson.getJsonObject("GraphQL", JsonObject())
                val graphQLEnabled = graphQLConfig.getBoolean("Enabled", true)

                // REST API Server (hosted on the same port as GraphQL)
                val restApiConfig = configJson.getJsonObject("RestApi", JsonObject())
                val restApiEnabled = restApiConfig.getBoolean("Enabled", true)
                val restApiServer = if (graphQLEnabled && restApiEnabled && this.archiveHandler != null) {
                    at.rocworks.extensions.RestApiServer(
                        vertx,
                        sessionHandler,
                        this.archiveHandler!!,
                        retainedStore,
                        userManager
                    )
                } else {
                    if (!restApiEnabled) logger.fine("REST API is disabled in configuration")
                    null
                }

                // Redfish Server
                val redfishConfig = configJson.getJsonObject("Redfish", JsonObject())
                val redfishEnabled = Monster.isFeatureEnabled(Features.Redfish) && redfishConfig.getBoolean("Enabled", true)
                val redfishPort = redfishConfig.getInteger("Port", 0)
                val redfishServer = if (redfishEnabled) {
                    val redfishMountPath = redfishConfig.getString("MountPath", "/redfish/v1")
                    val defaultChassisId = redfishConfig.getString("DefaultChassisId", "EdgeNode")
                    val defaultSystemId = redfishConfig.getString("DefaultSystemId", this.nodeName.ifBlank { "edge-node" })
                    val defaultManagerId = redfishConfig.getString("DefaultManagerId", "monstermq")
                    val anonymousEnabled = redfishConfig.getBoolean("AnonymousEnabled", true)

                    at.rocworks.extensions.redfish.RedfishServer(
                        host = "0.0.0.0",
                        port = redfishPort,
                        mountPath = redfishMountPath,
                        defaultChassisId = defaultChassisId,
                        defaultSystemId = defaultSystemId,
                        defaultManagerId = defaultManagerId,
                        anonymousEnabled = anonymousEnabled,
                        archiveHandler = this.archiveHandler,
                        sessionHandler = sessionHandler,
                        deviceConfigStore = deviceConfigStore,
                        userManager = userManager
                    )
                } else {
                    if (!redfishEnabled) logger.fine("Redfish server is disabled in configuration")
                    null
                }

                val graphQLServer = if (graphQLEnabled) {
                    val archiveGroupsMap = archiveGroups.associateBy { it.name }

                    GraphQLServer(
                        vertx,
                        configJson,
                        messageBus,
                        messageHandler,
                        retainedStore,
                        archiveGroupsMap,
                        userManager,
                        sessionStore,
                        queueStore,
                        sessionHandler,
                        metricsStore,
                        this.archiveHandler,
                        deviceConfigStore,
                        dataCatalogStore,
                        genAiProvider,
                        dashboardPath,
                        restApiServer,
                        redfishServer
                    )
                } else {
                    logger.fine("GraphQL server is disabled in configuration")
                    null
                }

                // HMI Sync Service
                val hmiConfig = configJson.getJsonObject("HMI", JsonObject())
                val hmiEnabled = Monster.isFeatureEnabled(Features.Hmi) || hmiConfig.getBoolean("Enabled", false)
                val hmiPath = Monster.getHmiPath(configJson)
                val hmiSyncEnabled = hmiConfig.getBoolean("SyncEnabled", true)
                val hmiSyncBaseTopic = hmiConfig.getString("SyncBaseTopic", "monstermq/hmi/sync")
                val hmiSyncService = if (hmiEnabled && !hmiPath.isNullOrBlank() && hmiSyncEnabled) {
                    at.rocworks.handlers.HmiSyncService(
                        vertx = vertx,
                        config = configJson,
                        sessionHandler = sessionHandler,
                        deviceStore = deviceConfigStore,
                        nodeId = this.nodeName.ifBlank { "local" },
                        baseTopic = hmiSyncBaseTopic
                    )
                } else null
                this.hmiSyncService = hmiSyncService


                // MQTT Servers: deployed with multiple instances so Vert.x spreads the
                // connections over several event loops instead of pinning all of them to one
                val mqttServerFactories = listOfNotNull<() -> MqttServer>(
                    if (useTcp>0) { { MqttServer(useTcp, false, false, maxMessageSize, tcpNoDelay, receiveBufferSize, sendBufferSize, sessionHandler, userManager, instances = mqttServerInstances) } } else null,
                    if (useWs>0) { { MqttServer(useWs, false, true, maxMessageSize, tcpNoDelay, receiveBufferSize, sendBufferSize, sessionHandler, userManager, instances = mqttServerInstances) } } else null,
                    if (useTcpSsl>0) { { MqttServer(
                        useTcpSsl, true, false, maxMessageSize, tcpNoDelay, receiveBufferSize, sendBufferSize, sessionHandler, userManager,
                        keyStorePath, keyStorePassword, keyStoreType, keyPath,
                        clientAuth, trustStorePath, trustStorePassword, trustStoreType, useIdentityAsUsername, autoCreateUser,
                        instances = mqttServerInstances
                    ) } } else null,
                    if (useWsSsl>0) { { MqttServer(
                        useWsSsl, true, true, maxMessageSize, tcpNoDelay, receiveBufferSize, sendBufferSize, sessionHandler, userManager,
                        wssKeyStorePath, wssKeyStorePassword, wssKeyStoreType, wssKeyPath,
                        instances = mqttServerInstances
                    ) } } else null
                )
                val servers = listOfNotNull(
                    if (useNats>0) NatsServer(useNats, sessionHandler, userManager) else null,
                    mcpServer,
                    prometheusServer,
                    i3xServer,
                    if (redfishServer != null && redfishPort > 0) redfishServer else null
                )

                // Deploy all verticles
                Future.succeededFuture<String>()
                    .compose { vertx.deployVerticle(messageHandler) }
                    .compose { vertx.deployVerticle(sessionHandler) }
                    .compose {
                        // Configure logging (in-memory log capture)
                        val loggingConfig = configJson.getJsonObject("Logging", JsonObject())
                        val memoryConfig = loggingConfig.getJsonObject("Memory", JsonObject())
                        val memoryLoggingEnabled = memoryConfig.getBoolean("Enabled", false)

                        if (memoryLoggingEnabled) {
                            try {
                                logger.fine("Installing log handler for system-wide log capture...")
                                SysLogHandler.install()
                                logger.info("Log handler installed successfully")
                            } catch (e: Exception) {
                                logger.severe("Failed to install log handler: ${e.message}")
                                throw e
                            }
                        } else {
                            logger.fine("Memory logging is disabled")
                        }

                        Future.succeededFuture<String>()
                    }
                    .compose {
                        // Deploy SyslogVerticle (independent of MQTT setting)
                        val loggingConfig = configJson.getJsonObject("Logging", JsonObject())
                        val memoryConfig = loggingConfig.getJsonObject("Memory", JsonObject())
                        val memoryEnabled = memoryConfig.getBoolean("Enabled", true)
                        val memoryEntries = memoryConfig.getInteger("Entries", 1000)

                        if (memoryEnabled) {
                            logger.fine("Deploying SyslogVerticle with memoryEntries=$memoryEntries")
                            val syslogVerticle = SyslogVerticle(true, memoryEntries)
                            vertx.deployVerticle(syslogVerticle)
                        } else {
                            logger.fine("In-memory syslog storage is disabled")
                            Future.succeededFuture<String>()
                        }
                    }
                    .compose { vertx.deployVerticle(userManager) }
                    .compose { vertx.deployVerticle(healthHandler) }
                    .compose {
                        // Resolve feature flags from top-level Features config block
                        val enabled = configuredFeatures(configJson)
                        logger.info("Enabled features: $enabled")
                        publishEnabledFeatures(vertx, enabled)
                    }
                    .compose {
                        if (Monster.isFeatureEnabled(Features.OpcUa)) {
                            val opcUaDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(opcUaExtension, opcUaDeploymentOptions)
                        } else {
                            logger.fine("OpcUa extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        if (opcUaServerExtension != null && Monster.isFeatureEnabled(Features.OpcUaServer)) {
                            vertx.deployVerticle(opcUaServerExtension)
                        } else {
                            Future.succeededFuture<String>()
                        }
                    }
                    .compose {
                        if (Monster.isFeatureEnabled(Features.MqttClient)) {
                            val mqttClientDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(mqttClientExtension, mqttClientDeploymentOptions)
                        } else {
                            logger.fine("MqttClient extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // Kafka Subscriber Extension
                        if (Monster.isFeatureEnabled(Features.Kafka)) {
                            val kafkaClientExtension = KafkaClientExtension()
                            val kafkaDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(kafkaClientExtension, kafkaDeploymentOptions)
                        } else {
                            logger.fine("Kafka extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // NATS Client Bridge Extension
                        if (Monster.isFeatureEnabled(Features.Nats)) {
                            val natsClientExtension = at.rocworks.devices.natsclient.NatsClientExtension()
                            val natsDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(natsClientExtension, natsDeploymentOptions)
                        } else {
                            logger.fine("Nats extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // Redis Client Bridge Extension
                        if (Monster.isFeatureEnabled(Features.Redis)) {
                            val redisClientExtension = at.rocworks.devices.redisclient.RedisClientExtension()
                            val redisDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(redisClientExtension, redisDeploymentOptions)
                        } else {
                            logger.fine("Redis extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        if (redisServer != null && Monster.isFeatureEnabled(Features.RedisServer)) {
                            vertx.deployVerticle(redisServer)
                        } else {
                            logger.fine("RedisServer extension disabled by Features config or RedisServer.Enabled=false")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        if (kafkaServerExtension != null && Monster.isFeatureEnabled(Features.KafkaServer)) {
                            val options = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(kafkaServerExtension, options)
                        } else {
                            logger.fine("Kafka Server extension disabled by Features config")
                            Future.succeededFuture<String>()
                        }
                    }
                    .compose {
                        // Telegram Client Bridge Extension
                        if (Monster.isFeatureEnabled(Features.Telegram)) {
                            val telegramClientExtension = at.rocworks.devices.telegramclient.TelegramClientExtension()
                            val telegramDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(telegramClientExtension, telegramDeploymentOptions)
                        } else {
                            logger.fine("Telegram extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // WinCC OA Client Extension (GraphQL-based)
                        if (Monster.isFeatureEnabled(Features.WinCCOa)) {
                            val winCCOaExtension = WinCCOaExtension()
                            val winCCOaDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(winCCOaExtension, winCCOaDeploymentOptions)
                        } else {
                            logger.fine("WinCCOa extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // OA Datapoint Bridge (native oa4j dpConnect for !OA/ topics)
                        // Only starts if running as MonsterOA (JManager) and enabled in config
                        val oaBridgeConfig = configJson.getJsonObject("Oa4jBridge")
                        if (oaBridgeConfig?.getBoolean("Enabled", false) == true) {
                            val namespace = oaBridgeConfig.getString("Namespace", "")
                            if (namespace.isNotEmpty()) {
                                val attributes = oaBridgeConfig.getJsonArray("Attributes")
                                    ?: io.vertx.core.json.JsonArray()
                                        .add("_online.._value")
                                        .add("_online.._stime")
                                        .add("_online.._status")
                                val bridgeConfig = JsonObject()
                                    .put("namespace", namespace)
                                    .put("attributes", attributes)
                                val oa4jBridge = Oa4jBridge()
                                val oaDeploymentOptions = DeploymentOptions().setConfig(bridgeConfig)
                                vertx.deployVerticle(oa4jBridge, oaDeploymentOptions)
                            } else {
                                logger.warning("Oa4jBridge enabled but no namespace configured")
                                Future.succeededFuture<String>()
                            }
                        } else {
                            Future.succeededFuture<String>()
                        }
                    }
                    .compose {
                        // WinCC Unified Client Extension
                        if (Monster.isFeatureEnabled(Features.WinCCUa)) {
                            val winCCUaExtension = WinCCUaExtension()
                            val winCCUaDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(winCCUaExtension, winCCUaDeploymentOptions)
                        } else {
                            logger.fine("WinCCUa extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // i3X Client Extension
                        if (Monster.isFeatureEnabled(Features.I3xClient)) {
                            val i3xClientExtension = I3xClientExtension()
                            val i3xDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(i3xClientExtension, i3xDeploymentOptions)
                        } else {
                            logger.fine("I3xClient extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // PLC4X Client Extension
                        if (Monster.isFeatureEnabled(Features.Plc4x)) {
                            val plc4xExtension = Plc4xExtension()
                            val plc4xDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(plc4xExtension, plc4xDeploymentOptions)
                        } else {
                            logger.fine("Plc4x extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // Neo4j Client Extension
                        if (Monster.isFeatureEnabled(Features.Neo4j)) {
                            val neo4jExtension = Neo4jExtension()
                            val neo4jDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(neo4jExtension, neo4jDeploymentOptions)
                        } else {
                            logger.fine("Neo4j extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // JDBC Logger Extension
                        if (Monster.isFeatureEnabled(Features.JdbcLogger)) {
                            val jdbcLoggerExtension = at.rocworks.logger.JDBCLoggerExtension()
                            val jdbcLoggerDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(jdbcLoggerExtension, jdbcLoggerDeploymentOptions)
                        } else {
                            logger.fine("JdbcLogger extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // InfluxDB Logger Extension
                        if (Monster.isFeatureEnabled(Features.InfluxDBLogger)) {
                            val influxDBLoggerExtension = at.rocworks.logger.InfluxDBLoggerExtension()
                            val influxDBLoggerDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(influxDBLoggerExtension, influxDBLoggerDeploymentOptions)
                        } else {
                            logger.fine("InfluxDBLogger extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // TimeBase Logger Extension
                        if (Monster.isFeatureEnabled(Features.TimeBaseLogger)) {
                            val timeBaseLoggerExtension = at.rocworks.logger.TimeBaseLoggerExtension()
                            val timeBaseLoggerDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(timeBaseLoggerExtension, timeBaseLoggerDeploymentOptions)
                        } else {
                            logger.fine("TimeBaseLogger extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // SparkplugB Decoder Extension
                        if (Monster.isFeatureEnabled(Features.SparkplugB)) {
                            val sparkplugBDecoderExtension = SparkplugBDecoderExtension()
                            val sparkplugBDecoderDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(sparkplugBDecoderExtension, sparkplugBDecoderDeploymentOptions)
                        } else {
                            logger.fine("SparkplugB extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // Flow Engine Extension
                        if (Monster.isFeatureEnabled(Features.FlowEngine)) {
                            val flowEngineExtension = FlowEngineExtension()
                            singleton?.flowEngineExtension = flowEngineExtension
                            val flowEngineDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(flowEngineExtension, flowEngineDeploymentOptions)
                        } else {
                            logger.fine("FlowEngine extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        if (metricsCollector != null) {
                            vertx.deployVerticle(metricsCollector)
                        } else {
                            Future.succeededFuture<String>()
                        }
                    }
                    .compose {
                        val mqttServerOptions = DeploymentOptions().setInstances(mqttServerInstances)
                        Future.all(
                            servers.map { vertx.deployVerticle(it) } +
                            mqttServerFactories.map { factory -> vertx.deployVerticle(java.util.function.Supplier<Deployable> { factory() }, mqttServerOptions) }
                        )
                    }
                    .compose {
                        // Agent Extension (must start AFTER MCP server and other servers are ready)
                        if (Monster.isFeatureEnabled(Features.Agents)) {
                            val agentExtension = at.rocworks.agents.AgentExtension()
                            val agentDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(agentExtension, agentDeploymentOptions)
                                .recover { error ->
                                    // Non-fatal: agents are optional
                                    logger.warning("AgentExtension not started: ${error.message}")
                                    Future.succeededFuture<String>()
                                }
                        } else {
                            logger.fine("Agents extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // Standalone Python/Starlark Script Extension
                        if (Monster.isFeatureEnabled(Features.PythonScripts)) {
                            val scriptExt = at.rocworks.devices.script.ScriptExtension(deviceConfigStore)
                            singleton?.scriptExtension = scriptExt
                            val scriptDeploymentOptions = DeploymentOptions().setConfig(configJson)
                            vertx.deployVerticle(scriptExt, scriptDeploymentOptions)
                                .recover { error ->
                                    logger.warning("ScriptExtension not started: ${error.message}")
                                    Future.succeededFuture<String>()
                                }
                        } else {
                            logger.fine("Script extension disabled by Features config")
                            Future.succeededFuture()
                        }
                    }
                    .compose {
                        // Start GraphQL server after all other components are ready
                        if (graphQLServer != null) {
                            logger.fine("Starting GraphQL server...")
                            // Run GraphQL server start asynchronously to avoid blocking
                            vertx.runOnContext {
                                try {
                                    graphQLServer.start()
                                } catch (e: Exception) {
                                    logger.severe("Failed to start GraphQL server: ${e.message}")
                                }
                            }
                        }
                        hmiSyncService?.start()
                        Future.succeededFuture<Unit>()
                    }
                    .onFailure {
                        logger.severe("Startup error: ${it.message}")
                        exitProcess(-1)
                    }
                    .onComplete {
                        logger.info("The Monster is ready.")
                    }
            }
        }.onFailure {
            logger.severe("Session store creation failed: ${it.message}")
        }
    }

    private fun getMessageBus(vertx: Vertx): Pair<IMessageBus, Future<String>> {
        val bus = try {
            createMessageBus(configJson)
        } catch (e: Exception) {
            logger.severe("Configuration Error: ${e.message}")
            exitProcess(1)
        }
        return bus to vertx.deployVerticle(bus as Verticle)
    }

    /**
     * Helper function to get store type with DefaultStoreType fallback
     */

    private fun getSessionStore(vertx: Vertx): Future<ISessionStoreAsync> {
        val promise = Promise.promise<ISessionStoreAsync>()
        val sessionStoreTypeStr = Monster.getSessionStoreType(configJson)
        val sessionStoreType = try {
            SessionStoreType.valueOf(sessionStoreTypeStr)
        } catch (e: IllegalArgumentException) {
            val supported = SessionStoreType.entries.joinToString(", ")
            logger.severe("Unsupported SessionStoreType '$sessionStoreTypeStr'. Supported values: $supported")
            exitProcess(1)
        }
        
        // For SQLite-backed stores, ensure SQLiteVerticle is deployed first
        val sqliteReady = if (sessionStoreType == SessionStoreType.SQLITE || sessionStoreType == SessionStoreType.MEMORY) {
            ensureSQLiteVerticleDeployed(vertx)
        } else {
            Future.succeededFuture("N/A")
        }
        
        sqliteReady.compose { _ ->
            val store = when (sessionStoreType) {
                SessionStoreType.POSTGRES -> {
                    SessionStorePostgres(postgresConfig.url, postgresConfig.user, postgresConfig.pass, postgresConfig.schema)
                }
                SessionStoreType.MONSTERDB -> {
                    val access = MonsterDB.access(configJson)
                    SessionStorePostgres(access.url, access.user, access.password, dialect = MonsterDB)
                }
                SessionStoreType.MONGODB -> {
                    SessionStoreMongoDB(mongoDbConfig.url, mongoDbConfig.database)
                }
                SessionStoreType.MEMORY -> {
                    SessionStoreSQLite(SQLiteDatabasePath.SESSION_MEMORY, SessionStoreType.MEMORY)
                }
                SessionStoreType.SQLITE -> {
                    val configDbPath = "${sqliteConfig.path}/monstermq.db"
                    SessionStoreSQLite(configDbPath)
                }
            }
            val options: DeploymentOptions = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
            vertx.deployVerticle(store, options).compose { _ ->
                val async = SessionStoreAsync(store)
                vertx.deployVerticle(async).map { async }
            }
        }.onComplete { result ->
            if (result.succeeded()) {
                promise.complete(result.result())
            } else {
                promise.fail(result.cause())
            }
        }

        return promise.future()
    }

    private fun getQueueStore(vertx: Vertx): Future<IQueueStoreAsync> {
        val promise = Promise.promise<IQueueStoreAsync>()
        val queueStoreTypeStr = Monster.getQueueStoreType(configJson)
        val queueStoreType = try {
            QueueStoreType.valueOf(queueStoreTypeStr)
        } catch (e: IllegalArgumentException) {
            val supported = QueueStoreType.entries.joinToString(", ")
            logger.severe("Unsupported QueueStoreType '$queueStoreTypeStr'. Supported values: $supported")
            exitProcess(1)
        }

        val sqliteReady = if (queueStoreType == QueueStoreType.SQLITE) {
            ensureSQLiteVerticleDeployed(vertx)
        } else {
            Future.succeededFuture("N/A")
        }

        sqliteReady.compose { _ ->
            val vtSeconds = configJson.getInteger("QueueVisibilityTimeoutSeconds", 30)
            val maxQueueSizePerClient = configJson.getInteger("MaxQueuedMessagesPerClient", 10000)
            val store: IQueueStoreSync = when (queueStoreType) {
                QueueStoreType.MEMORY -> QueueStoreMemory(vtSeconds, maxQueueSizePerClient)
                QueueStoreType.POSTGRES -> QueueStorePostgres(
                    postgresConfig.url,
                    postgresConfig.user,
                    postgresConfig.pass,
                    postgresConfig.schema,
                    vtSeconds
                )
                QueueStoreType.MONSTERDB -> {
                    val access = MonsterDB.access(configJson)
                    QueueStorePostgres(access.url, access.user, access.password, null, vtSeconds, MonsterDB)
                }
                QueueStoreType.MONGODB -> QueueStoreMongoDB(
                    mongoDbConfig.url,
                    mongoDbConfig.database,
                    vtSeconds
                )
                QueueStoreType.SQLITE -> {
                    val configDbPath = "${sqliteConfig.path}/monstermq.db"
                    QueueStoreSQLite(configDbPath, vtSeconds)
                }
            }

            val options = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
            vertx.deployVerticle(store as AbstractVerticle, options).compose { _ ->
                val async = QueueStoreAsync(store)
                vertx.deployVerticle(async).map { async as IQueueStoreAsync }
            }
        }.onComplete { result ->
            if (result.succeeded()) {
                promise.complete(result.result())
            } else {
                promise.fail(result.cause())
            }
        }

        return promise.future()
    }

    private fun getMessageStore(vertx: Vertx,
                                name: String, storeType:
                                MessageStoreType): Pair<IMessageStore?, Future<Void>> {
        val promise = Promise.promise<Void>()
        val store = when (storeType) {
            MessageStoreType.NONE -> {
                promise.complete()
                null
            }
            MessageStoreType.MEMORY -> {
                val store = MessageStoreMemory(name)
                vertx.deployVerticle(store).onSuccess { promise.complete() }.onFailure { promise.fail(it) }
                store
            }
            MessageStoreType.POSTGRES -> {
                val store = MessageStorePostgres(name, postgresConfig.url, postgresConfig.user, postgresConfig.pass, postgresConfig.schema)
                val options: DeploymentOptions = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                vertx.deployVerticle(store, options).onSuccess { promise.complete() }.onFailure { promise.fail(it) }
                store
            }
            MessageStoreType.CRATEDB -> {
                val store = MessageStoreCrateDB(name, crateDbConfig.url, crateDbConfig.user, crateDbConfig.pass)
                val options: DeploymentOptions = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                vertx.deployVerticle(store, options).onSuccess { promise.complete() }.onFailure { promise.fail(it) }
                store
            }
            MessageStoreType.HAZELCAST -> {
                val clusterManager = this.clusterManager
                if (clusterManager != null) {
                    val store = MessageStoreHazelcast(name, clusterManager.hazelcastInstance)
                    vertx.deployVerticle(store).onSuccess { promise.complete() }.onFailure { promise.fail(it) }
                    store
                } else {
                    logger.severe("Cannot create Hazelcast message store with this cluster manager.")
                    exitProcess(-1)
                }
            }
            MessageStoreType.MONGODB -> {
                val store = MessageStoreMongoDB(name, mongoDbConfig.url, mongoDbConfig.database)
                val options: DeploymentOptions = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                vertx.deployVerticle(store, options).onSuccess { promise.complete() }.onFailure { promise.fail(it) }
                store
            }
            MessageStoreType.SQLITE -> {
                val configDbPath = "${sqliteConfig.path}/monstermq.db"
                val store = MessageStoreSQLite(name, configDbPath)
                val options: DeploymentOptions = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                ensureSQLiteVerticleDeployed(vertx).compose { _ ->
                    vertx.deployVerticle(store, options)
                }.onSuccess { promise.complete() }.onFailure { promise.fail(it) }
                store
            }
            MessageStoreType.MONSTERDB -> {
                val access = MonsterDB.access(configJson)
                val store = MessageStorePostgres(name, access.url, access.user, access.password, dialect = MonsterDB)
                val options: DeploymentOptions = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                vertx.deployVerticle(store, options).onSuccess { promise.complete() }.onFailure { promise.fail(it) }
                store
            }
            MessageStoreType.WINCCOA -> {
                promise.fail("WINCCOA is not supported for this store")
                null
            }
        }
        return store to promise.future()
    }

    private fun validateSQLiteDirectory(configJson: JsonObject) {
        fun isSqliteType(type: String?): Boolean = type == "SQLITE"

        val sessionStoreType = Monster.getSessionStoreType(configJson)
        val retainedStoreType = Monster.getRetainedStoreType(configJson)
        val queueStoreType = Monster.getQueueStoreType(configJson)
        val configStoreType = Monster.getConfigStoreType(configJson)
        val archiveGroups = configJson.getJsonArray("ArchiveGroups")

        // Check if SQLite is used anywhere
        val sqliteUsed = isSqliteType(sessionStoreType) ||
                        isSqliteType(retainedStoreType) ||
                        isSqliteType(queueStoreType) ||
                        isSqliteType(configStoreType) ||
                        (archiveGroups?.any { group ->
                            val g = group as JsonObject
                            isSqliteType(g.getString("LastValType")) ||
                            isSqliteType(g.getString("LastValueStoreType")) ||
                            isSqliteType(g.getString("RetainedStoreType")) ||
                            isSqliteType(g.getString("ArchiveType")) ||
                            isSqliteType(g.getString("StoreType"))
                        } ?: false)

        if (sqliteUsed) {
            val sqliteDir = File(sqliteConfig.path)
            if (!sqliteDir.exists()) {
                if (!sqliteDir.mkdirs()) {
                    logger.severe("SQLite directory '${sqliteConfig.path}' does not exist and could not be created. Please check permissions or update SQLite.Path.")
                    exitProcess(1)
                }
                logger.info("Created SQLite directory: '${sqliteConfig.path}'")
            }
            if (!sqliteDir.isDirectory()) {
                logger.severe("SQLite path '${sqliteConfig.path}' is not a directory. Please ensure it points to a valid directory.")
                exitProcess(1)
            }
            if (!sqliteDir.canWrite()) {
                logger.severe("SQLite directory '${sqliteConfig.path}' is not writable. Please check permissions.")
                exitProcess(1)
            }
            logger.fine("SQLite directory validated: '${sqliteConfig.path}'")
        }
    }

}
