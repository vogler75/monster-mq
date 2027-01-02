package at.rocworks.handlers

import at.rocworks.Monster
import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.data.PurgeResult
import at.rocworks.data.TopicTree
import at.rocworks.stores.IMessageArchive
import at.rocworks.stores.IMessageStore
import at.rocworks.stores.MessageArchiveNone
import at.rocworks.stores.MessageArchiveType
import at.rocworks.stores.MessageStoreMemory
import at.rocworks.stores.MessageStoreNone
import at.rocworks.stores.MessageStoreType
import at.rocworks.stores.MessageStoreHazelcast
import at.rocworks.stores.PayloadFormat
import at.rocworks.stores.cratedb.MessageArchiveCrateDB
import at.rocworks.stores.cratedb.MessageStoreCrateDB
import at.rocworks.stores.mongodb.MessageArchiveMongoDB
import at.rocworks.stores.mongodb.MessageStoreMongoDB
import at.rocworks.stores.monsterdb.MessageArchiveMonsterDB
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.MessageArchivePostgres
import at.rocworks.stores.postgres.MessageStorePostgres
import at.rocworks.stores.questdb.MessageArchiveQuestDB
import at.rocworks.stores.sqlite.MessageArchiveSQLite
import at.rocworks.stores.sqlite.MessageStoreSQLite
import at.rocworks.stores.sqlite.SQLiteDatabasePath
import io.vertx.core.AbstractVerticle
import io.vertx.core.DeploymentOptions
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.ThreadingModel
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.runBlocking
import java.time.Instant
import java.util.concurrent.Callable
import java.util.concurrent.atomic.AtomicInteger

class ArchiveGroup(
    val name: String,
    val topicFilter: List<String>,
    val retainedOnly: Boolean,
    private val lastValType: MessageStoreType,
    private val archiveType: MessageArchiveType,
    val payloadFormat: PayloadFormat = PayloadFormat.DEFAULT,
    private val lastValRetentionMs: Long? = null,
    private val archiveRetentionMs: Long? = null,
    private val purgeIntervalMs: Long? = null,
    private val lastValRetentionStr: String? = null,
    private val archiveRetentionStr: String? = null,
    private val purgeIntervalStr: String? = null,
    private val maxMemoryEntries: Long? = null,
    private val databaseConnectionName: String? = null,
    private val redisDbNumber: Int? = null,
    private val databaseConfig: JsonObject,
    val queueType: String = "NONE",
    val queueSize: Int = 100000,
    val bulkSize: Int = 4000,
    val bulkTimeoutMs: Long = 250L,
    val queueDiskPath: String = "data/queue",
    val lastValReadOnly: Boolean = false,
    val archiveReadOnly: Boolean = false
) : AbstractVerticle() {

    private val logger = Utils.getLogger(this::class.java, name)
    val filterTree: TopicTree<Boolean, Boolean> = TopicTree()

    @Volatile
    var lastValStore: IMessageStore? = null
        private set
    @Volatile
    var archiveStore: IMessageArchive? = null
        private set

    // True if messages go to an archive, also while it is not ready yet
    @Volatile
    var hasArchive = false
        private set

    // True if messages can be written to the archive: it is connected and its table was created
    @Volatile
    var isArchiveReady = false
        private set
    private val archiveLock = Any()

    // With a number, because threads of an earlier start of this group can still be blocked
    private val workerPoolName = "archive-group-$name-${workerPoolNumber.incrementAndGet()}"

    private val timers = mutableListOf<Long>()

    // Track child verticle deployments so we can properly clean them up
    private val childDeployments = mutableListOf<String>()
    @Volatile
    private var isStopping = false

    init {
        topicFilter.forEach { filterTree.add(it, key=true, value=true) }
    }

    private fun waitForTableReady(
        store: IMessageStore,
        name: String,
        maxWaitSeconds: Int = 300,
        pollIntervalMs: Long = 1000
    ): Boolean {
        val startTime = System.currentTimeMillis()
        val deadline = startTime + (maxWaitSeconds * 1000)
        var lastLogTime = startTime

        while (System.currentTimeMillis() < deadline) {
            // Check if archive group is being stopped
            if (isStopping) {
                logger.info("Archive group is being stopped, stopping wait for table [$name]")
                return false
            }

            try {
                // Check if table exists using runBlocking to bridge suspend and blocking contexts
                val exists = runBlocking { store.tableExists() }

                if (exists) {
                    logger.info("Table for [$name] is ready")
                    return true
                }
            } catch (e: Exception) {
                logger.fine { "Error checking if table [$name] exists: ${e.message}" }
            }

            // Log progress every 30 seconds
            val now = System.currentTimeMillis()
            if (now - lastLogTime > 30_000) {
                val elapsed = (now - startTime) / 1000
                logger.info("Still waiting for table [$name] to exist... (${elapsed}s elapsed)")
                lastLogTime = now
            }

            // Sleep for poll interval
            Thread.sleep(pollIntervalMs)
        }

        logger.warning("Timeout waiting for table [$name] to exist after ${maxWaitSeconds}s")
        return false
    }

    /**
     * For the group and its database stores. They have their own threads, because an unreachable database can block
     * four of them for a long time, and the broker must not run out of worker threads.
     */
    fun deploymentOptions(): DeploymentOptions = DeploymentOptions()
        .setThreadingModel(ThreadingModel.WORKER)
        .setWorkerPoolName(workerPoolName)
        .setWorkerPoolSize(5)

    override fun start(startPromise: Promise<Void>) {
        logger.info("Starting ArchiveGroup [$name] - deploying stores and waiting for LastValueStore")

        // Deploy stores and wait for critical ones to complete before reporting success
        vertx.runOnContext {
            var isStarted = false
            fun completeStart() {
                isStarted = true
                // The archive is started in background, but it must be known before the group gets its first message
                createMessageArchive(archiveType, "${name}Archive") { archiveReady ->
                    isArchiveReady = true
                    if (archiveReady) {
                        // Start retention scheduling for Archive store now that it's ready
                        startArchiveRetentionScheduling()
                    }
                }
                startPromise.complete()
            }

            // The start of the broker must not wait for an unreachable database
            val timerId = vertx.setTimer(LAST_VALUE_STORE_TIMEOUT_MS) {
                logger.warning("ArchiveGroup [$name] started without LastValueStore - it is still not ready and continues in background")
                completeStart()
            }
            createMessageStore(lastValType, "${name}Lastval") { storeReady ->
                vertx.cancelTimer(timerId)
                if (storeReady) {
                    logger.info("ArchiveGroup [$name] started successfully - LastValueStore is ready")

                    // LastVal store uses automatic LRU eviction, no scheduling needed

                    if (!isStarted) completeStart()
                } else if (!isStarted) {
                    logger.severe("ArchiveGroup [$name] failed to start - LastValueStore initialization failed")
                    startPromise.fail("Failed to initialize LastValueStore")
                } else if (!isStopping) {
                    logger.severe("ArchiveGroup [$name] is running, but its LastValueStore initialization failed")
                }
            }
        }
    }

    /** Writes the messages to the archive. Throws if the archive did not take them. */
    fun writeToArchive(messages: List<BrokerMessage>) {
        val archive = archiveStore.takeIf { isArchiveReady } ?: throw IllegalStateException("The archive is not ready")
        synchronized(archiveLock) { archive.addHistory(messages) }
    }

    override fun stop(stopPromise: Promise<Void>) {
        logger.info("Stopping ArchiveGroup [$name] and cleaning up child deployments")

        isStopping = true
        stopRetentionScheduling()

        // Directly stop stores in case child verticles were still connecting or not yet in childDeployments
        try { lastValStore?.stopStore() } catch (e: Exception) { logger.fine { "Error stopping lastValStore: ${e.message}" } }
        try { archiveStore?.stopStore() } catch (e: Exception) { logger.fine { "Error stopping archiveStore: ${e.message}" } }

        // Clean up child verticle deployments
        if (childDeployments.isNotEmpty()) {
            logger.info("Undeploying ${childDeployments.size} child verticles for ArchiveGroup [$name]")

            val undeployFutures = childDeployments.map { deploymentId ->
                logger.fine { "Undeploying child verticle: $deploymentId" }
                vertx.undeploy(deploymentId).recover { error ->
                    logger.finer("Child verticle $deploymentId already undeployed or not found: ${error.message}")
                    Future.succeededFuture<Void>() // Continue even if undeploy fails
                }
            }

            Future.all(undeployFutures).onComplete { _ ->
                logger.info("Child verticle cleanup completed for ArchiveGroup [$name]")
                childDeployments.clear()
                lastValStore = null
                archiveStore = null

                logger.info("ArchiveGroup [$name] stopped")
                stopPromise.complete()
            }
        } else {
            lastValStore = null
            archiveStore = null

            logger.info("ArchiveGroup [$name] stopped")
            stopPromise.complete()
        }
    }

    fun getLastValRetentionMs(): Long? = lastValRetentionMs
    fun getArchiveRetentionMs(): Long? = archiveRetentionMs
    fun getPurgeIntervalMs(): Long? = purgeIntervalMs

    fun getLastValRetention(): String? = lastValRetentionStr
    fun getArchiveRetention(): String? = archiveRetentionStr
    fun getPurgeInterval(): String? = purgeIntervalStr
    fun getLastValType(): MessageStoreType = lastValType
    fun getArchiveType(): MessageArchiveType = archiveType
    fun getDatabaseConnectionName(): String? = databaseConnectionName
    fun getRedisDbNumber(): Int? = redisDbNumber ?: if (name == "Default") 0 else null

    fun populateFromRetainedStore(retainedStore: IMessageStore? = null) {
        if (lastValType != MessageStoreType.MEMORY && (lastValType != MessageStoreType.HAZELCAST || Monster.isClustered())) return
        val store = lastValStore ?: return
        val rs = retainedStore ?: Monster.getRetainedStore() ?: return
        try {
            val matching = mutableListOf<BrokerMessage>()
            rs.findMatchingMessages("#") { msg ->
                if (msg.isRetain && (!retainedOnly || msg.isRetain)) {
                    if (topicFilter.isEmpty() || filterTree.isTopicNameMatching(msg.topicName)) {
                        matching.add(msg)
                    }
                }
                true
            }
            if (matching.isNotEmpty()) {
                logger.info("Populated ${matching.size} retained message(s) to memory store for ArchiveGroup [$name]")
                store.addAll(matching)
            }
        } catch (e: Exception) {
            logger.warning("Failed to populate retained messages for ArchiveGroup [$name]: ${e.message}")
        }
    }

    private fun createMessageStore(storeType: MessageStoreType, storeName: String, callback: (Boolean) -> Unit) {
        if (isStopping) {
            logger.info("Skipping MessageStore [$storeName] creation - ArchiveGroup is stopping")
            callback(false)
            return
        }
        logger.info("Creating MessageStore [$storeName] of type [$storeType] with callback")

        when (storeType) {
            MessageStoreType.NONE -> {
                lastValStore = MessageStoreNone
                logger.info("MessageStore [$storeName] set to NONE")
                callback(true)
            }
            MessageStoreType.MEMORY -> {
                val store = MessageStoreMemory(storeName, maxMemoryEntries)
                lastValStore = store
                val options = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                vertx.deployVerticle(store, options).onComplete { result ->
                    if (result.succeeded()) {
                        if (!isStopping) {
                            childDeployments.add(result.result())
                            logger.info("MessageStore [$storeName] deployed successfully")
                            callback(true)
                        } else {
                            vertx.undeploy(result.result())
                            logger.info("MessageStore [$storeName] deployed but immediately undeployed due to stop")
                            callback(false)
                        }
                    } else {
                        logger.warning("Failed to deploy MessageStore [$storeName]: ${result.cause()?.message}")
                        lastValStore = null
                        callback(false)
                    }
                }
            }
            MessageStoreType.HAZELCAST -> {
                if (!Monster.isClustered()) {
                    logger.warning("Hazelcast store type requested for [$storeName] but clustering is not enabled. Falling back to MEMORY store. Use -cluster flag to enable Hazelcast.")
                    val store = MessageStoreMemory(storeName, maxMemoryEntries)
                    lastValStore = store
                    val options = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                    vertx.deployVerticle(store, options).onComplete { result ->
                        if (result.succeeded()) {
                            if (!isStopping) {
                                childDeployments.add(result.result())
                                logger.info("Memory MessageStore [$storeName] deployed as fallback for Hazelcast")
                                callback(true)
                            } else {
                                vertx.undeploy(result.result())
                                logger.info("Memory MessageStore [$storeName] deployed but immediately undeployed due to stop")
                                callback(false)
                            }
                        } else {
                            logger.warning("Failed to deploy Memory MessageStore [$storeName]: ${result.cause()?.message}")
                            lastValStore = null
                            callback(false)
                        }
                    }
                } else {
                    try {
                        val clusterManager = Monster.getClusterManager()
                        if (clusterManager != null) {
                            val store = MessageStoreHazelcast(storeName, clusterManager.hazelcastInstance)
                            lastValStore = store
                            val options = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                            vertx.deployVerticle(store, options).onComplete { result ->
                                if (result.succeeded()) {
                                    if (!isStopping) {
                                        childDeployments.add(result.result())
                                        logger.info("Hazelcast MessageStore [$storeName] deployed successfully")
                                        callback(true)
                                    } else {
                                        vertx.undeploy(result.result())
                                        logger.info("Hazelcast MessageStore [$storeName] deployed but immediately undeployed due to stop")
                                        callback(false)
                                    }
                                } else {
                                    logger.warning("Failed to deploy Hazelcast MessageStore [$storeName]: ${result.cause()?.message}")
                                    lastValStore = null
                                    callback(false)
                                }
                            }
                        } else {
                            logger.warning("Hazelcast store type requested for [$storeName] but cluster manager is not available. Falling back to MEMORY store.")
                            val store = MessageStoreMemory(storeName, maxMemoryEntries)
                            lastValStore = store
                            val options = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                            vertx.deployVerticle(store, options).onComplete { result ->
                                if (result.succeeded()) {
                                    if (!isStopping) {
                                        childDeployments.add(result.result())
                                        logger.info("Memory MessageStore [$storeName] deployed as fallback for Hazelcast")
                                        callback(true)
                                    } else {
                                        vertx.undeploy(result.result())
                                        logger.info("Memory MessageStore [$storeName] deployed but immediately undeployed due to stop")
                                        callback(false)
                                    }
                                } else {
                                    logger.warning("Failed to deploy Memory MessageStore [$storeName]: ${result.cause()?.message}")
                                    lastValStore = null
                                    callback(false)
                                }
                            }
                        }
                    } catch (e: Exception) {
                        logger.warning("Error creating Hazelcast MessageStore [$storeName]: ${e.message}. Falling back to MEMORY store.")
                        val store = MessageStoreMemory(storeName)
                        lastValStore = store
                        val options = DeploymentOptions().setThreadingModel(ThreadingModel.WORKER)
                        vertx.deployVerticle(store, options).onComplete { result ->
                            if (result.succeeded()) {
                                if (!isStopping) {
                                    childDeployments.add(result.result())
                                    logger.info("Memory MessageStore [$storeName] deployed as fallback for Hazelcast")
                                    callback(true)
                                } else {
                                    vertx.undeploy(result.result())
                                    logger.info("Memory MessageStore [$storeName] deployed but immediately undeployed due to stop")
                                    callback(false)
                                }
                            } else {
                                logger.warning("Failed to deploy Memory MessageStore [$storeName]: ${result.cause()?.message}")
                                lastValStore = null
                                callback(false)
                            }
                        }
                    }
                }
            }
            MessageStoreType.POSTGRES, MessageStoreType.CRATEDB, MessageStoreType.MONGODB, MessageStoreType.SQLITE, MessageStoreType.MONSTERDB -> {
                createDatabaseMessageStore(storeType, storeName) { success ->
                    callback(success)
                }
            }
            MessageStoreType.WINCCOA -> {
                logger.severe("WINCCOA stores need MonsterMQ Edge embedded in the WinCC OA manager (WCCOAmmq) with WinCCOaNative.Namespace enabled")
                callback(false)
            }
        }
    }

    private fun createDatabaseMessageStore(storeType: MessageStoreType, storeName: String, callback: (Boolean) -> Unit) {
        try {
            val store = when (storeType) {
                MessageStoreType.POSTGRES -> {
                    val postgres = databaseConfig.getJsonObject("Postgres")
                    MessageStorePostgres(
                        storeName,
                        postgres.getString("Url"),
                        postgres.getString("User"),
                        postgres.getString("Pass"),
                        null,
                        payloadFormat
                    )
                }
                MessageStoreType.CRATEDB -> {
                    val cratedb = databaseConfig.getJsonObject("CrateDB")
                    MessageStoreCrateDB(
                        storeName,
                        cratedb.getString("Url"),
                        cratedb.getString("User"),
                        cratedb.getString("Pass"),
                        payloadFormat
                    )
                }
                MessageStoreType.MONGODB -> {
                    val mongodb = databaseConfig.getJsonObject("MongoDB")
                    MessageStoreMongoDB(
                        storeName,
                        mongodb.getString("Url"),
                        mongodb.getString("Database", "monstermq")
                    )
                }
                MessageStoreType.SQLITE -> {
                    val archiveGroupName = storeName.removeSuffix("Lastval")
                    val dbPath = "${SQLiteDatabasePath.directory(databaseConfig)}/monstermq-${archiveGroupName}-lastval.db"
                    MessageStoreSQLite(
                        storeName,
                        dbPath
                    )
                }
                MessageStoreType.MONSTERDB -> {
                    val monsterdb = databaseConfig.getJsonObject("MonsterDB")
                    MessageStorePostgres(
                        storeName,
                        monsterdb.getString("Url").let { if (lastValReadOnly) MonsterDB.readOnlyUrl(it) else it },
                        monsterdb.getString("User", ""),
                        monsterdb.getString("Pass", ""),
                        null,
                        payloadFormat,
                        MonsterDB
                    )
                }
                else -> {
                    callback(false)
                    return
                }
            }
            lastValStore = store
            vertx.deployVerticle(store, deploymentOptions()).onComplete { result ->
                if (result.succeeded()) {
                    if (!isStopping) {
                        childDeployments.add(result.result())
                        logger.info("${storeType.name} MessageStore [$storeName] deployed successfully")

                        // Leader creates table, non-leader waits for it
                        val leaderNodeId = HealthHandler.getLeaderNodeId(vertx)
                        val currentNodeId = Monster.getClusterNodeId(vertx)
                        val isLeader = leaderNodeId == currentNodeId

                        if (isLeader) {
                            logger.info("Leader node, initializing table for store [$storeName]")
                            vertx.executeBlocking(Callable {
                                runBlocking {
                                    store.createTable()
                                }
                            }).onComplete { createResult ->
                                if (createResult.succeeded() && createResult.result()) {
                                    logger.info("Table initialization completed for store [$storeName]")
                                    callback(true)
                                } else {
                                    logger.warning("Failed to initialize table for store [$storeName]")
                                    callback(false)
                                }
                            }
                        } else {
                            logger.info("Non-leader node, waiting for store table [$storeName] to be initialized by leader")
                            vertx.executeBlocking(Callable {
                                waitForTableReady(store, storeName, maxWaitSeconds = 300, pollIntervalMs = 1000)
                            }).onComplete { waitResult ->
                                if (waitResult.succeeded() && waitResult.result()) {
                                    logger.info("Table is ready for [$storeName]")
                                    callback(true)
                                } else {
                                    logger.warning("Timeout or error waiting for table [$storeName]")
                                    callback(false)
                                }
                            }
                        }
                    } else {
                        vertx.undeploy(result.result())
                        logger.info("${storeType.name} MessageStore [$storeName] deployed but immediately undeployed due to stop")
                        lastValStore = null
                        callback(false)
                    }
                } else {
                    logger.warning("Failed to deploy ${storeType.name} MessageStore [$storeName]: ${result.cause()?.message}")
                    lastValStore = null
                    callback(false)
                }
            }
        } catch (e: Exception) {
            logger.warning("Error creating ${storeType.name} MessageStore [$storeName]: ${e.message}")
            lastValStore = null
            callback(false)
        }
    }

    private fun createMessageArchive(archiveType: MessageArchiveType, archiveName: String, callback: (Boolean) -> Unit) {
        if (isStopping) {
            logger.info("Skipping MessageArchive [$archiveName] creation - ArchiveGroup is stopping")
            callback(false)
            return
        }
        logger.info("Creating MessageArchive [$archiveName] of type [$archiveType] with callback")

        when (archiveType) {
            MessageArchiveType.NONE -> {
                archiveStore = MessageArchiveNone
                hasArchive = true
                logger.info("MessageArchive [$archiveName] set to NONE")
                callback(true)
            }
            MessageArchiveType.POSTGRES, MessageArchiveType.CRATEDB, MessageArchiveType.QUESTDB, MessageArchiveType.MONGODB, MessageArchiveType.SQLITE, MessageArchiveType.MONSTERDB -> {
                createDatabaseMessageArchive(archiveType, archiveName) { success ->
                    callback(success)
                }
            }
            MessageArchiveType.WINCCOA -> {
                logger.severe("WINCCOA stores need MonsterMQ Edge embedded in the WinCC OA manager (WCCOAmmq) with WinCCOaNative.Namespace enabled")
                callback(false)
            }
        }
    }

    private fun createDatabaseMessageArchive(archiveType: MessageArchiveType, archiveName: String, attempt: Int = 0, callback: (Boolean) -> Unit) {
        try {
            val archive = when (archiveType) {
                MessageArchiveType.POSTGRES -> {
                    val postgres = databaseConfig.getJsonObject("Postgres")
                    MessageArchivePostgres(
                        archiveName,
                        postgres.getString("Url"),
                        postgres.getString("User"),
                        postgres.getString("Pass"),
                        payloadFormat
                    )
                }
                MessageArchiveType.CRATEDB -> {
                    val cratedb = databaseConfig.getJsonObject("CrateDB")
                    MessageArchiveCrateDB(
                        archiveName,
                        cratedb.getString("Url"),
                        cratedb.getString("User"),
                        cratedb.getString("Pass"),
                        payloadFormat
                    )
                }
                MessageArchiveType.QUESTDB -> {
                    val questdb = databaseConfig.getJsonObject("QuestDB")
                    MessageArchiveQuestDB(
                        archiveName,
                        questdb.getString("Url"),
                        questdb.getString("User"),
                        questdb.getString("Pass"),
                        payloadFormat
                    )
                }
                MessageArchiveType.MONGODB -> {
                    val mongodb = databaseConfig.getJsonObject("MongoDB")
                    MessageArchiveMongoDB(
                        archiveName,
                        mongodb.getString("Url"),
                        mongodb.getString("Database", "monstermq"),
                        payloadFormat
                    )
                }
                MessageArchiveType.SQLITE -> {
                    val archiveGroupName = archiveName.removeSuffix("Archive")
                    val dbPath = "${SQLiteDatabasePath.directory(databaseConfig)}/monstermq-${archiveGroupName}-archive.db"
                    MessageArchiveSQLite(
                        archiveName,
                        dbPath,
                        payloadFormat
                    )
                }
                MessageArchiveType.MONSTERDB -> {
                    val monsterdb = databaseConfig.getJsonObject("MonsterDB")
                    MessageArchiveMonsterDB(
                        archiveName,
                        monsterdb.getString("Url").let { if (archiveReadOnly) MonsterDB.readOnlyUrl(it) else it },
                        monsterdb.getString("User", ""),
                        monsterdb.getString("Pass", ""),
                        payloadFormat
                    )
                }
                else -> {
                    callback(false)
                    return
                }
            }
            archiveStore = archive
            hasArchive = true
            vertx.deployVerticle(archive, deploymentOptions()).onComplete { result ->
                if (result.succeeded()) {
                    if (!isStopping) {
                        childDeployments.add(result.result())
                        logger.info("${archiveType.name} MessageArchive [$archiveName] deployed successfully")
                        initArchiveTable(archive, archiveName, callback = callback)
                    } else {
                        vertx.undeploy(result.result())
                        logger.info("${archiveType.name} MessageArchive [$archiveName] deployed but immediately undeployed due to stop")
                        archiveStore = null
                        callback(false)
                    }
                } else {
                    logger.warning("Failed to deploy ${archiveType.name} MessageArchive [$archiveName]: ${result.cause()?.message}")
                    archiveStore = null
                    retryArchive(attempt) { createDatabaseMessageArchive(archiveType, archiveName, it, callback) }
                }
            }
        } catch (e: Exception) {
            logger.warning("Error creating ${archiveType.name} MessageArchive [$archiveName]: ${e.message}")
            archiveStore = null
            callback(false)
        }
    }

    /** Leader creates table, non-leader waits for it. Goes on until the table exists, also if the leader changes. */
    private fun initArchiveTable(archive: IMessageArchive, archiveName: String, attempt: Int = 0, callback: (Boolean) -> Unit) {
        val isLeader = HealthHandler.getLeaderNodeId(vertx) == Monster.getClusterNodeId(vertx)
        if (isLeader) {
            logger.info("Leader node, initializing table for archive [$archiveName]")
        } else {
            logger.info("Non-leader node, waiting for archive table [$archiveName] to be initialized by leader")
        }
        vertx.executeBlocking(Callable {
            // Not while messages are written: an error would roll them back too, the archive has only one connection
            synchronized(archiveLock) {
                runBlocking {
                    val isCreated = isLeader && archive.createTable()
                    Pair(isCreated, isCreated || archive.tableExists())
                }
            }
        }, false).onComplete { result ->
            if (isStopping) return@onComplete
            val (isCreated, exists) = result.result() ?: Pair(false, false)
            if (isCreated || (exists && !isLeader)) {
                logger.info("Archive table [$archiveName] ready")
                callback(true)
            } else {
                if (isLeader) logger.warning("Failed to initialize table for archive [$archiveName]")
                // Write to an existing table without the right to create it. A table in another schema may not be found.
                if (exists || attempt == 3) callback(false)
                if (!exists) retryArchive(attempt) { initArchiveTable(archive, archiveName, it, callback) }
            }
        }
    }

    /** Tries again after 1, 2, 4 ... 256 seconds */
    private fun retryArchive(attempt: Int, action: (Int) -> Unit) {
        if (isStopping) return
        vertx.setTimer(1000L shl minOf(attempt, 8)) { if (!isStopping) action(attempt + 1) }
    }

    private fun startArchiveRetentionScheduling() {
        // Schedule archive purge if configured
        if (archiveStore != null && archiveRetentionMs != null && purgeIntervalMs != null) {
            val timerId = vertx.setPeriodic(purgeIntervalMs) { _ ->
                purgeArchiveStore()
            }
            timers.add(timerId)

            logger.info("Scheduled Archive purge for [$name] every ${purgeIntervalMs}ms with retention ${archiveRetentionMs}ms")
        } else {
            logger.fine { "Archive retention scheduling not configured for [$name] - store: ${archiveStore != null}, retention: $archiveRetentionMs, interval: $purgeIntervalMs" }
        }
    }

    private fun stopRetentionScheduling() {
        logger.fine { "Stopping retention scheduling for [$name]" }

        // Cancel all timers
        timers.forEach { timerId ->
            vertx.cancelTimer(timerId)
        }
        timers.clear()
    }

    private fun purgeArchiveStore() {
        if (archiveReadOnly) {
            logger.fine { "Archive [$name] is read-only, skipping Archive purge" }
            return
        }
        val retentionMs = archiveRetentionMs ?: return
        val messageArchive = archiveStore ?: return

        // Only let the cluster leader execute the purge to prevent concurrent purging overhead on Hazelcast
        if (Monster.isClustered() && !HealthHandler.isLeader(vertx)) {
            logger.fine { "Non-leader node, skipping Archive purge for [$name]" }
            return
        }

        // Use cluster-wide distributed lock to ensure only one node performs purging
        val lockName = "purge-lock-$name-Archive"
        val sharedData = vertx.sharedData()

        sharedData.getLockWithTimeout(lockName, 30000).onComplete { lockResult ->
            if (lockResult.succeeded()) {
                val lock = lockResult.result()
                logger.fine { "Acquired purge lock for Archive store [$name] - starting purge" }

                vertx.executeBlocking(Callable<PurgeResult> {
                    val olderThan = Instant.now().minusMillis(retentionMs)
                    logger.fine { "Starting Archive purge for [$name] - removing messages older than $olderThan" }

                    messageArchive.purgeOldMessages(olderThan)
                }).onComplete { asyncResult ->
                    // Always release the lock
                    lock.release()

                    if (asyncResult.succeeded()) {
                        val result = asyncResult.result()
                        if (result.deletedCount > 0 || result.elapsedTimeMs > 30000) {
                            logger.info("Archive purge for [$name] completed: deleted ${result.deletedCount} messages in ${result.elapsedTimeMs}ms")
                        } else {
                            logger.fine { "Archive purge for [$name] completed: deleted ${result.deletedCount} messages in ${result.elapsedTimeMs}ms" }
                        }

                        // Warn if purge takes too long
                        if (result.elapsedTimeMs > 30000) {
                            logger.warning("Archive purge for [$name] took ${result.elapsedTimeMs}ms - consider adjusting purge interval or retention period")
                        }
                    } else {
                        logger.severe("Error during Archive purge for [$name]: ${asyncResult.cause()?.message}")
                    }
                }
            } else {
                // Lock acquisition failed - another node is likely purging or lock timed out
                logger.fine { "Could not acquire purge lock for Archive store [$name] - skipping purge (likely another cluster node is purging)" }
            }
        }
    }



    companion object {
        private const val LAST_VALUE_STORE_TIMEOUT_MS = 5000L
        private val workerPoolNumber = AtomicInteger()

        fun fromConfig(config: JsonObject, databaseConfig: JsonObject, isClustered: Boolean = false): ArchiveGroup {
            val name = config.getString("Name") ?: config.getString("name") ?: "ArchiveGroup"
            val topicFilter = (config.getJsonArray("TopicFilter") ?: config.getJsonArray("topicFilter"))?.map { it as String } ?: emptyList()
            val retainedOnly = config.getBoolean("RetainedOnly") ?: config.getBoolean("retainedOnly") ?: false

            val lastValTypeStr = config.getString("LastValType") ?: config.getString("lastValType") ?: "NONE"
            val lastValType = MessageStoreType.valueOf(lastValTypeStr)
            val archiveTypeStr = config.getString("ArchiveType") ?: config.getString("archiveType") ?: "NONE"
            val archiveType = MessageArchiveType.valueOf(archiveTypeStr)

            // Validate database configuration requirements
            validateStoreConfiguration(name, lastValType, "LastValueStore", databaseConfig, isClustered)
            validateArchiveConfiguration(name, archiveType, "Archive", databaseConfig)

            // Parse retention configuration
            val lastValRetentionStr = config.getString("LastValRetention") ?: config.getString("lastValRetention")
            val archiveRetentionStr = config.getString("ArchiveRetention") ?: config.getString("archiveRetention")
            val purgeIntervalStr = config.getString("PurgeInterval") ?: config.getString("purgeInterval")

            val lastValRetentionMs = Utils.parseDuration(lastValRetentionStr)
            val archiveRetentionMs = Utils.parseDuration(archiveRetentionStr)
            val purgeIntervalMs = Utils.parseDuration(purgeIntervalStr)

            // Detect if LastValRetention is size-based (ends with "k") or time-based
            val maxMemoryEntries = if (lastValRetentionStr != null && lastValRetentionStr.endsWith("k")) {
                lastValRetentionMs  // Already parsed as count (e.g., "50k" → 50000)
            } else if (lastValRetentionStr != null && lastValType == MessageStoreType.MEMORY) {
                // Non-null, non-size-based retention with MEMORY store is invalid
                throw IllegalArgumentException(
                    "Archive group '$name' uses MEMORY LastValType but LastValRetention '$lastValRetentionStr' is time-based. " +
                    "Memory store requires size-based retention (e.g., '50k' for 50,000 entries). " +
                    "Use 'LastValRetention: \"50k\"' format instead, or switch to a persistent store (POSTGRES, CRATEDB, MONGODB, SQLITE, MONSTERDB)."
                )
            } else {
                null  // No retention configured, or time-based for non-memory stores
            }

            val payloadFormatStr = config.getString("PayloadFormat") ?: config.getString("payloadFormat") ?: "DEFAULT"
            val payloadFormat = PayloadFormat.parse(payloadFormatStr)

            val queueType = (config.getString("QueueType") ?: config.getString("queueType") ?: "NONE").uppercase()
            val queueSize = config.getInteger("QueueSize") ?: config.getInteger("queueSize") ?: 100000
            val bulkSize = config.getInteger("BulkSize") ?: config.getInteger("bulkSize") ?: 4000
            val bulkTimeoutMs = config.getLong("BulkTimeoutMs") ?: config.getLong("bulkTimeoutMs") ?: 250L
            val queueDiskPath = config.getString("QueueDiskPath") ?: config.getString("queueDiskPath") ?: "data/queue"
            val databaseConnectionName = config.getString("DatabaseConnectionName") ?: config.getString("databaseConnectionName")
            val redisDbNumber = config.getInteger("RedisDbNumber") ?: config.getInteger("redisDbNumber")
            val lastValReadOnly = config.getBoolean("LastValReadOnly") ?: config.getBoolean("lastValReadOnly") ?: false
            val archiveReadOnly = config.getBoolean("ArchiveReadOnly") ?: config.getBoolean("archiveReadOnly") ?: false

            return ArchiveGroup(
                name = name,
                topicFilter = topicFilter,
                retainedOnly = retainedOnly,
                lastValType = lastValType,
                archiveType = archiveType,
                payloadFormat = payloadFormat,
                lastValRetentionMs = lastValRetentionMs,
                archiveRetentionMs = archiveRetentionMs,
                purgeIntervalMs = purgeIntervalMs,
                lastValRetentionStr = lastValRetentionStr,
                archiveRetentionStr = archiveRetentionStr,
                purgeIntervalStr = purgeIntervalStr,
                maxMemoryEntries = maxMemoryEntries,
                databaseConnectionName = databaseConnectionName,
                redisDbNumber = redisDbNumber,
                databaseConfig = databaseConfig,
                queueType = queueType,
                queueSize = queueSize,
                bulkSize = bulkSize,
                bulkTimeoutMs = bulkTimeoutMs,
                queueDiskPath = queueDiskPath,
                lastValReadOnly = lastValReadOnly,
                archiveReadOnly = archiveReadOnly
            )
        }

        private fun validateStoreConfiguration(archiveName: String, storeType: MessageStoreType, storeTypeName: String, databaseConfig: JsonObject, isClustered: Boolean) {
            when (storeType) {
                MessageStoreType.POSTGRES -> {
                    val postgres = databaseConfig.getJsonObject("Postgres")
                    if (postgres == null || postgres.getString("Url").isNullOrEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use POSTGRES $storeTypeName: PostgreSQL configuration (Url) not found or empty")
                    }
                }
                MessageStoreType.CRATEDB -> {
                    val cratedb = databaseConfig.getJsonObject("CrateDB")
                    if (cratedb == null || cratedb.getString("Url").isNullOrEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use CRATEDB $storeTypeName: CrateDB configuration (Url) not found or empty")
                    }
                }
                MessageStoreType.MONGODB -> {
                    val mongodb = databaseConfig.getJsonObject("MongoDB")
                    if (mongodb == null || mongodb.getString("Url").isNullOrEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use MONGODB $storeTypeName: MongoDB configuration (Url) not found or empty")
                    }
                }
                MessageStoreType.SQLITE -> {
                    if (SQLiteDatabasePath.directory(databaseConfig).isEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use SQLITE $storeTypeName: SQLite configuration (Path) is empty")
                    }
                }
                MessageStoreType.MONSTERDB -> {
                    MonsterDB.configError(databaseConfig.getJsonObject("MonsterDB"))?.let {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use MONSTERDB $storeTypeName: $it")
                    }
                }
                MessageStoreType.HAZELCAST -> {
                    if (!isClustered) {
                        // Will fall back to MEMORY store at runtime with warning
                        // Cannot log here as this is a companion object function
                    }
                }
                MessageStoreType.MEMORY, MessageStoreType.NONE, MessageStoreType.WINCCOA -> {
                    // No validation needed for memory/none stores
                }
            }
        }

        private fun validateArchiveConfiguration(archiveName: String, archiveType: MessageArchiveType, storeTypeName: String, databaseConfig: JsonObject) {
            when (archiveType) {
                MessageArchiveType.POSTGRES -> {
                    val postgres = databaseConfig.getJsonObject("Postgres")
                    if (postgres == null || postgres.getString("Url").isNullOrEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use POSTGRES $storeTypeName: PostgreSQL configuration (Url) not found or empty")
                    }
                }
                MessageArchiveType.CRATEDB -> {
                    val cratedb = databaseConfig.getJsonObject("CrateDB")
                    if (cratedb == null || cratedb.getString("Url").isNullOrEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use CRATEDB $storeTypeName: CrateDB configuration (Url) not found or empty")
                    }
                }
                MessageArchiveType.QUESTDB -> {
                    val questdb = databaseConfig.getJsonObject("QuestDB")
                    if (questdb == null || questdb.getString("Url").isNullOrEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use QUESTDB $storeTypeName: QuestDB configuration (Url) not found or empty")
                    }
                }
                MessageArchiveType.MONGODB -> {
                    val mongodb = databaseConfig.getJsonObject("MongoDB")
                    if (mongodb == null || mongodb.getString("Url").isNullOrEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use MONGODB $storeTypeName: MongoDB configuration (Url) not found or empty")
                    }
                }
                MessageArchiveType.SQLITE -> {
                    if (SQLiteDatabasePath.directory(databaseConfig).isEmpty()) {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use SQLITE $storeTypeName: SQLite configuration (Path) is empty")
                    }
                }
                MessageArchiveType.MONSTERDB -> {
                    MonsterDB.configError(databaseConfig.getJsonObject("MonsterDB"))?.let {
                        throw IllegalArgumentException("Archive group '$archiveName' cannot use MONSTERDB $storeTypeName: $it")
                    }
                }
                MessageArchiveType.NONE, MessageArchiveType.WINCCOA -> {
                    // No validation needed for none archive
                }
            }
        }
    }
}
