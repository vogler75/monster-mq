package at.rocworks.handlers

import at.rocworks.data.TopicTree

import at.rocworks.Const
import at.rocworks.bus.EventBusAddresses
import at.rocworks.Monster
import at.rocworks.MqttClient
import at.rocworks.Utils
import at.rocworks.bus.IMessageBus
import at.rocworks.bus.MessageCopies
import at.rocworks.extensions.Oa4jBridge
import at.rocworks.cluster.DataReplicator
import at.rocworks.cluster.SetMapReplicator
import at.rocworks.data.*
import at.rocworks.stores.IQueueStoreAsync
import at.rocworks.stores.ISessionStoreAsync
import at.rocworks.stores.QueueStoreType
import at.rocworks.virtualtrees.VirtualTopicTreeManager
import at.rocworks.virtualtrees.VtResolver
import java.util.concurrent.locks.ReentrantLock
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.AbstractVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.Message
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.BlockingQueue
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import kotlin.concurrent.withLock

open class SessionHandler(
    private val sessionStore: ISessionStoreAsync,
    private val queueStore: IQueueStoreAsync,
    private val messageBus: IMessageBus,
    val messageHandler: MessageHandler,
    private val enqueueMessages: Boolean
): AbstractVerticle() {
    private val logger = Utils.getLogger(this::class.java)

    // Dual-index subscription manager: exact (O(1)) + wildcard (O(depth))
    // This replaces the single TopicTree for better performance with large subscription counts
    private val subscriptionManager = SubscriptionManager()
    private val clientStatus = ConcurrentHashMap<String, ClientStatus>() // ClientId + Status

    // Distributed client-to-node mapping using ClusterDataReplicator
    private lateinit var clientNodeMapping: DataReplicator<String> // ClientId -> NodeId

    // Track which nodes have subscriptions for each topic using ClusterSetMapReplicator
    private lateinit var topicNodeMapping: SetMapReplicator // TopicFilter -> Set<NodeId>

    // ClientIds with a persistent session, on whichever node. Used by queuedByPublisher.
    private lateinit var persistentSessions: DataReplicator<Boolean>

    // Metrics tracking
    private val clientMetrics = ConcurrentHashMap<String, SessionMetrics>() // ClientId -> Metrics
    private val clientDetails = ConcurrentHashMap<String, ClientDetails>() // ClientId -> Session details

    // Message bus metrics (inter-node communication)
    private val messageBusOut = AtomicLong(0) // Messages sent to other nodes
    private val messageBusIn = AtomicLong(0)  // Messages received from other nodes
    private val countBusOut: () -> Unit = { messageBusOut.incrementAndGet() }

    var peerLinkManager: at.rocworks.peerlink.PeerLinkManager? = null
    var peerLinkReceiveBus: Boolean = true
    var peerLinkReceiveQueue: Boolean = true
    var peerLinkReceiveBridgeOutbound: Boolean = false

    // Timestamp tracking for rate calculations
    private var lastMetricsResetTime = System.currentTimeMillis()
    private val messageBusLastResetTime = AtomicLong(System.currentTimeMillis())

    // One queue for both, otherwise the store could write a removal and a new subscription in the wrong order
    private data class SubscriptionChange(val subscription: MqttSubscription, val isAdded: Boolean)
    private val subscriptionQueue = WriteQueue<SubscriptionChange>("SubscriptionQueue", Monster.getSubscriptionQueueSize())

    // Messages to write to the queue store. seq orders them against session deletion (delClient),
    // see sessionDeletedSeq.
    private data class QueuedMessage(val message: BrokerMessage, val clientIds: List<String>, val seq: Long) {
        val receipt = message.receipt // The message loses it after the routing

        // The queue has a row with the payload for each client
        fun size() = clientIds.size * rowSize(message)
    }
    private val msgAddQueue = WriteQueue("MsgAddQueue", Monster.getMessageQueueSize(), QueuedMessage::size)
    private val queueSeq = AtomicLong(0)
    // clientId -> (queueSeq at the time its session was deleted, wall clock time). The batch writer
    // drops messages enqueued for a session before it was deleted (e.g. by Clean Start), otherwise
    // they would land in the queue after the delete and be delivered to the new session
    // (3.1.1 [MQTT-3.1.2-6], 5.0 [MQTT-3.1.2-4]). Entries are pruned after a minute.
    private val sessionDeletedSeq = ConcurrentHashMap<String, Pair<Long, Long>>()
    private val msgDelQueue = WriteQueue<Pair<String, String>>("MsgDelQueue", Monster.getMessageQueueSize())

    // Entries added to and written from msgDelQueue, and who waits for how many of them
    private val removalsAdded = AtomicLong()
    private val removalsWritten = AtomicLong()
    private val removalWaiters = ConcurrentLinkedQueue<Pair<Long, Promise<Void>>>()

    // Use unified EventBus addresses
    private val subscriptionAddAddress = EventBusAddresses.Cluster.SUBSCRIPTION_ADD
    private val subscriptionDelAddress = EventBusAddresses.Cluster.SUBSCRIPTION_DELETE
    private val clientStatusAddress = EventBusAddresses.Cluster.CLIENT_STATUS
    private val clientMappingAddress = EventBusAddresses.Cluster.CLIENT_NODE_MAPPING
    private val topicMappingAddress = EventBusAddresses.Cluster.TOPIC_NODE_MAPPING
    private fun nodeMessageAddress(nodeId: String) = EventBusAddresses.Node.messages(nodeId)
    private fun localNodeMessageAddress() = nodeMessageAddress(Monster.getClusterNodeId(vertx))

    // Whether all nodes write to the same queue. Local stores do not become shared by clustering.
    private val isQueueShared by lazy {
        Monster.isClustered() && queueStore.getType() in setOf(QueueStoreType.POSTGRES, QueueStoreType.MONGODB, QueueStoreType.MONSTERDB)
    }

    /** For which persistent sessions this node queues a QoS 1/2 message. */
    private enum class QueueScope {
        ALL_SESSIONS, // it received the message from the publisher
        LOCAL_CLIENTS, // every node queues for its own clients
        NONE // the node that forwarded the message has queued it
    }

    // Removed: sparkplugHandler - replaced by SparkplugB Decoder Device system
    // SparkplugB decoding is now managed through configurable decoder devices

    private val inFlightMessages = HashMap<String, ArrayBlockingQueue<BrokerMessage>>()

    // Bulk messaging buffers
    private data class BulkMessageBuffer(
        val messages: ArrayBlockingQueue<BrokerMessage>,
        var lastFlushTime: Long = System.currentTimeMillis(),
        val lock: ReentrantLock = ReentrantLock()
    )

    private val bulkMessagingEnabled = Monster.isBulkMessagingEnabled()
    private val bulkMessagingTimeoutMs = Monster.getBulkMessagingTimeoutMs()
    private val bulkMessagingBulkSize = Monster.getBulkMessagingBulkSize()

    private val clientBulkBuffer = ConcurrentHashMap<String, BulkMessageBuffer>()
    private val nodeBulkBuffer = ConcurrentHashMap<String, BulkMessageBuffer>()
    private var bulkFlushTimerId: Long = -1
    private var bulkMessagingMetricsTimerId: Long = -1

    // For bulk messaging per-second rate calculations
    private var lastBulkMessagingMetricsTime = System.currentTimeMillis()
    private val bulkMessagingClientsAdded = AtomicLong(0)      // Messages added to client buffers
    private val bulkMessagingClientsFlushed = AtomicLong(0)    // Messages flushed from client buffers
    private val bulkMessagingNodesAdded = AtomicLong(0)        // Messages added to node buffers
    private val bulkMessagingNodesFlushed = AtomicLong(0)      // Messages flushed from node buffers
    private var lastBulkMessagingClientsAdded = 0L
    private var lastBulkMessagingClientsFlushed = 0L
    private var lastBulkMessagingNodesAdded = 0L
    private var lastBulkMessagingNodesFlushed = 0L

    // Publish bulk processing (topic grouping + worker threads)
    private data class PublishBulkBuffer(
        val messages: ArrayBlockingQueue<BrokerMessage>,
        var lastFlushTime: Long = System.currentTimeMillis(),
        val lock: ReentrantLock = ReentrantLock()
    )

    private val publishBulkProcessingEnabled = Monster.isPublishBulkProcessingEnabled()
    private val publishBulkTimeoutMs = Monster.getPublishBulkTimeoutMs()
    private val publishBulkSize = Monster.getPublishBulkSize()
    private val publishWorkerThreads = Monster.getPublishWorkerThreads()
    private val acknowledgeAfterWrite = Monster.isAcknowledgeAfterWrite()

    private val publishBulkBuffer = PublishBulkBuffer(ArrayBlockingQueue(publishBulkSize * 2))
    private var publishBatchFlushTimerId: Long = -1
    private var publishWorkerPool: PublishWorkerPool? = null
    @Volatile private var isPublisherWaiting = false // for a message in the buffer
    private var publishWorkerLogTimerId: Long = -1

    // Message listeners for external subscribers (e.g., GraphQL subscriptions)
    // Map: listenerId -> (topic filters, callback function)
    private val messageListeners = ConcurrentHashMap<String, Pair<List<String>, (BrokerMessage) -> Unit>>()

    // Track subscription cleanup for GraphQL listeners (listenerId -> topic filters)
    private val graphqlListenerTopics = ConcurrentHashMap<String, List<String>>()

    // Session expiry timers for MQTT v5 clients
    private val sessionExpiryTimers = ConcurrentHashMap<String, Long>()

    // Active client instances for duplicate client ID coordination
    private val activeClientInstances = ConcurrentHashMap<String, String>()

    // Packet ids of incoming QoS 2 messages until their PUBREL, also across reconnects, and when each is stored
    private val incomingQos2InFlight = ConcurrentHashMap<String, ConcurrentHashMap<Int, Future<Void>>>()
    private val incomingQos2Completed = ConcurrentHashMap<String, ConcurrentHashMap.KeySetView<Int, Boolean>>()
    // Clients that came from another node, until it has sent their packet ids
    private val packetIdRequests = ConcurrentHashMap<String, Future<Void>>()

    private class WaitingMessage(val message: BrokerMessage, val stored: Future<Void>) {
        fun isSame(other: BrokerMessage) = message.qosLevel == other.qosLevel && message.topicName == other.topicName &&
            message.payload.contentEquals(other.payload)
    }
    // Messages without an acknowledgement because they are not stored yet, by client id and packet id
    private val waitingMessages = ConcurrentHashMap<Pair<String, Int>, WaitingMessage>()

    private fun commandAddress() = EventBusAddresses.Node.commands(deploymentID())
    private fun metricsAddress() = EventBusAddresses.Node.metrics(Monster.getClusterNodeId(vertx))
    // REMOVED: messageAddress() - no longer using broadcast message bus


    companion object {
        // Use global command key from Const to ensure interoperability with clients (e.g., MqttClient.consumeCommand)
        const val COMMAND_SUBSCRIBE = "S"
        const val COMMAND_UNSUBSCRIBE = "U"
        private const val SUBSCRIPTION_ORIGIN_NODE_HEADER = "OriginNodeId"
        private const val SESSIONS_QUEUED_HEADER = "SessionsQueued"
        private const val QOS2_PACKET_IDS_HEADER = "Qos2PacketIds"
        private const val RELEASE_CLIENT_TIMEOUT_MS = 2000L
        private const val ROUTE_CLEAN_UP_DELAY_MS = 1000L
        private const val DATABASE_RETRY_MS = 5000L // when the database is not available
        private const val LOST_SESSIONS_BATCH = 1000 // sessions of a failed node ended in one step
        private val WRITTEN: Future<Void> = Future.succeededFuture()
        // For addresses of this node: such a request can get lost in the cluster while a failed node is removed
        private val LOCAL_ONLY = DeliveryOptions().setLocalOnly(true)

        private fun rowSize(message: BrokerMessage) = message.payload.size + 256L
    }

    enum class ClientStatus {
        UNKNOWN, CREATED, ONLINE, PAUSED, DELETE
    }

    data class SessionMetrics(
        val messagesIn: AtomicLong = AtomicLong(0),
        val messagesOut: AtomicLong = AtomicLong(0),
        var lastResetTime: Long = System.currentTimeMillis(),
        val inFlightMessagesRcv: AtomicLong = AtomicLong(0),
        val inFlightMessagesSnd: AtomicLong = AtomicLong(0),
        val messagesDropped: AtomicLong = AtomicLong(0)
    )

    data class ClientDetails(
        val nodeId: String,
        val clientAddress: String?,
        val cleanSession: Boolean,
        val sessionExpiryInterval: Int?,
        val information: String?
    )

    override fun start(startPromise: Promise<Void>) {
        logger.fine("Start session handler.")

        // Initialize cluster data replicators
        clientNodeMapping = DataReplicator(vertx, clientMappingAddress)
        topicNodeMapping = SetMapReplicator(vertx, topicMappingAddress)
        persistentSessions = DataReplicator(vertx, EventBusAddresses.Cluster.PERSISTENT_SESSIONS)

        // Register codec for client-node mapping (still needed for compatibility with HealthHandler if needed)
        vertx.eventBus().registerDefaultCodec(ClientNodeMapping::class.java, ClientNodeMappingCodec())

        vertx.eventBus().consumer<String>(EventBusAddresses.Node.clientMoved(Monster.getClusterNodeId(vertx))) { message ->
            // Not at once, the new node of the client may not be known here yet
            vertx.setTimer(ROUTE_CLEAN_UP_DELAY_MS) {
                subscriptionManager.getSubscriptions(message.body()).forEach { removeOwnRouteIfUnused(it) }
                // The client can use its packet ids for other messages meanwhile
                if (clientNodeMapping.get(message.body()) != Monster.getClusterNodeId(vertx)) clearIncomingQos2State(message.body())
            }
        }

        vertx.eventBus().consumer<MqttSubscription>(subscriptionAddAddress) { message ->
            val originNodeId = message.headers().get(SUBSCRIPTION_ORIGIN_NODE_HEADER)
            if (originNodeId != Monster.getClusterNodeId(vertx)) {
                applySubscriptionAdded(message.body(), originNodeId)
            }
        }


        vertx.eventBus().consumer<MqttSubscription>(subscriptionDelAddress) { message ->
            val originNodeId = message.headers().get(SUBSCRIPTION_ORIGIN_NODE_HEADER)
            if (originNodeId != Monster.getClusterNodeId(vertx)) {
                applySubscriptionDeleted(message.body())
            }
        }

        // Log the replication mode
        if (Monster.isClustered()) {
            logger.fine("Using ClusterDataReplicator for distributed data synchronization in cluster mode")
        } else {
            logger.fine("Using ClusterDataReplicator in local mode (no replication)")
        }

        vertx.eventBus().consumer<JsonObject>(EventBusAddresses.Cluster.SESSIONS_LOST) { sessionsLost(it.body()) }

        vertx.eventBus().consumer<JsonObject>(clientStatusAddress) { message ->
            logger.fine { "Client status [${message.body()}]" }
            val clientId = message.body().getString("ClientId", "")
            val status = ClientStatus.valueOf(message.body().getString("Status", ""))
            val deliveryOptions = DeliveryOptions(JsonObject().put("NodeId", Monster.getClusterNodeId(vertx)))

            when (status) {
                ClientStatus.CREATED -> {
                    clientStatus[clientId] = ClientStatus.CREATED
                    message.reply(true, deliveryOptions)
                }
                ClientStatus.ONLINE -> {
                    inFlightMessages[clientId]?.let { messages ->
                        logger.fine { "Publishing [${messages.count()}] in-flight messages to client [${clientId}] [${Utils.getCurrentFunctionName()}]" }
                        messages.forEach { message -> sendMessageToClient(clientId, message)}
                    }
                    inFlightMessages.remove(clientId)
                    clientStatus[clientId] = ClientStatus.ONLINE
                    message.reply(true, deliveryOptions)
                }
                ClientStatus.PAUSED -> {
                    clientStatus[clientId] = ClientStatus.PAUSED
                    message.reply(true, deliveryOptions)
                }
                ClientStatus.DELETE -> {
                    clientStatus.remove(clientId)
                    // Messages buffered for the deleted session must not reach a new session
                    if (isQueueShared) dropMessagesWaitingForQueue(clientId)
                    inFlightMessages.remove(clientId)
                    // The session has ended, maybe on another node: a will waiting here for its delay is published now
                    publishPendingWill(clientId)
                    message.reply(true, deliveryOptions)
                }
                else -> {
                    logger.warning("Unknown client status [${message.body()}] [${Utils.getCurrentFunctionName()}]")
                    message.reply(false, deliveryOptions)
                }
            }
        }

        vertx.eventBus().consumer<JsonObject>(commandAddress()) { message ->
            message.body()?.let { payload ->
                logger.finest { "Received request [${payload}] [${Utils.getCurrentFunctionName()}]" }
                when (payload.getString(Const.COMMAND_KEY)) {
                    COMMAND_SUBSCRIBE -> subscribeCommand(message)
                    COMMAND_UNSUBSCRIBE -> unsubscribeCommand(message)
                    else -> logger.warning("Unknown command [${payload}] [${Utils.getCurrentFunctionName()}]")
                }
            }
        }

        // Metrics query handler
        vertx.eventBus().consumer<JsonObject>(metricsAddress()) { message ->
            val metrics = JsonObject()
            var totalMessagesIn = 0L
            var totalMessagesOut = 0L
            var totalMessagesDropped = 0L

            clientMetrics.values.forEach { sessionMetrics ->
                totalMessagesIn += sessionMetrics.messagesIn.get()
                totalMessagesOut += sessionMetrics.messagesOut.get()
                totalMessagesDropped += sessionMetrics.messagesDropped.get()
            }

            val subStats = subscriptionManager.getStats()
            metrics.put("messagesIn", totalMessagesIn)
                   .put("messagesOut", totalMessagesOut)
                   .put("messagesDropped", totalMessagesDropped)
                   .put("publisherPauses", Backpressure.pauseCount.get())
                   .put("nodeSessionCount", clientMetrics.size)
                   .put("messageBusIn", messageBusIn.get())
                   .put("messageBusOut", messageBusOut.get())
                   .put("subscriptionCount", subStats.totalExactSubscriptions + subStats.totalWildcardSubscriptions)
                   .put("exactTopics", subStats.totalExactTopics)
                   .put("exactSubscriptions", subStats.totalExactSubscriptions)
                   .put("wildcardPatterns", subStats.totalWildcardPatterns)
                   .put("clientNodeMappingSize", clientNodeMapping.size())
                   .put("topicNodeMappingSize", topicNodeMapping.size())

            message.reply(metrics)
        }

        // Metrics and reset handler - returns current values and resets counters to 0
        vertx.eventBus().consumer<JsonObject>(EventBusAddresses.Node.metricsAndReset(Monster.getClusterNodeId(vertx))) { message ->
            val currentTime = System.currentTimeMillis()
            val metrics = JsonObject()
            var totalMessagesIn = 0L
            var totalMessagesOut = 0L
            var totalMessagesDropped = 0L
            var totalMessagesInRate = 0.0
            var totalMessagesOutRate = 0.0
            val sessionMetricsArray = io.vertx.core.json.JsonArray()

            // Collect all client metrics with connection statistics
            val clientStatsFutures = mutableListOf<Future<Void>>()

            clientMetrics.forEach { (clientId, sessionMetrics) ->
                val inCount = sessionMetrics.messagesIn.getAndSet(0)
                val outCount = sessionMetrics.messagesOut.getAndSet(0)
                val droppedCount = sessionMetrics.messagesDropped.getAndSet(0)

                // Calculate duration since last reset for this client
                val duration = (currentTime - sessionMetrics.lastResetTime) / 1000.0 // seconds
                val inRate = if (duration > 0) kotlin.math.round(inCount / duration) else 0.0
                val outRate = if (duration > 0) kotlin.math.round(outCount / duration) else 0.0

                // Update last reset time
                sessionMetrics.lastResetTime = currentTime

                totalMessagesIn += inCount
                totalMessagesOut += outCount
                totalMessagesDropped += droppedCount
                totalMessagesInRate += inRate
                totalMessagesOutRate += outRate

                // Build client metrics object
                val clientMetricsJson = JsonObject()
                    .put("clientId", clientId)
                    .put("messagesIn", inCount)
                    .put("messagesOut", outCount)
                    .put("messagesDropped", droppedCount)
                    .put("messagesInRate", inRate)
                    .put("messagesOutRate", outRate)

                // Try to get connection statistics from the client (if it's an MQTT client)
                val statsPromise = Promise.promise<Void>()
                val statsRequest = JsonObject().put(Const.COMMAND_KEY, Const.COMMAND_STATISTICS)
                vertx.eventBus().request<JsonObject>(
                    MqttClient.getCommandAddress(clientId),
                    statsRequest,
                    io.vertx.core.eventbus.DeliveryOptions().setSendTimeout(100)
                ).onComplete { statsResult ->
                    if (statsResult.succeeded()) {
                        val stats = statsResult.result().body()
                        clientMetricsJson
                            .put("connected", stats.getBoolean("connected", false))
                            .put("lastPing", stats.getString("lastPing", ""))
                            .put("inFlightMessagesRcv", stats.getInteger("inFlightMessagesRcv", 0))
                            .put("inFlightMessagesSnd", stats.getInteger("inFlightMessagesSnd", 0))
                    }
                    // Add metrics regardless of success or failure
                    sessionMetricsArray.add(clientMetricsJson)
                    statsPromise.complete()
                }

                clientStatsFutures.add(statsPromise.future())
            }

            // Wait for all connection statistics to be collected, then reply
            Future.all(clientStatsFutures).onComplete { _ ->
                // Calculate message bus rates
                val messageBusInCount = messageBusIn.getAndSet(0)
                val messageBusOutCount = messageBusOut.getAndSet(0)
                val lastBusResetTime = messageBusLastResetTime.getAndSet(currentTime)
                val busDuration = (currentTime - lastBusResetTime) / 1000.0 // seconds
                val messageBusInRate = if (busDuration > 0) kotlin.math.round(messageBusInCount / busDuration) else 0.0
                val messageBusOutRate = if (busDuration > 0) kotlin.math.round(messageBusOutCount / busDuration) else 0.0

                val subStats = subscriptionManager.getStats()
                metrics.put("messagesIn", totalMessagesIn)
                       .put("messagesOut", totalMessagesOut)
                       .put("messagesInRate", totalMessagesInRate)
                       .put("messagesOutRate", totalMessagesOutRate)
                       .put("messagesDropped", totalMessagesDropped)
                       .put("nodeSessionCount", clientMetrics.size)
                       .put("messageBusIn", messageBusInCount)
                       .put("messageBusOut", messageBusOutCount)
                       .put("messageBusInRate", messageBusInRate)
                       .put("messageBusOutRate", messageBusOutRate)
                       .put("subscriptionCount", subStats.totalExactSubscriptions + subStats.totalWildcardSubscriptions)
                       .put("exactTopics", subStats.totalExactTopics)
                       .put("exactSubscriptions", subStats.totalExactSubscriptions)
                       .put("wildcardPatterns", subStats.totalWildcardPatterns)
                       .put("clientNodeMappingSize", clientNodeMapping.size())
                       .put("topicNodeMappingSize", topicNodeMapping.size())
                       .put("sessionMetrics", sessionMetricsArray)
                message.reply(metrics)
            }
        }

        // Individual session metrics handler - non-destructive
        vertx.eventBus().consumer<JsonObject>(EventBusAddresses.Node.sessionMetrics(Monster.getClusterNodeId(vertx), "*")) { message ->
            val requestedClientId = message.headers().get("clientId")

            if (requestedClientId != null) {
                val sessionMetrics = clientMetrics[requestedClientId]
                if (sessionMetrics != null) {
                    getClientMetricsWithStats(requestedClientId).onComplete { statsResult ->
                        if (statsResult.succeeded()) {
                            val metrics = statsResult.result()
                            val response = JsonObject()
                                .put("clientId", requestedClientId)
                                .put("messagesIn", metrics.messagesIn)
                                .put("messagesOut", metrics.messagesOut)
                                .put("connected", metrics.connected ?: false)
                                .put("lastPing", metrics.lastPing ?: "")
                                .put("inFlightMessagesRcv", metrics.inFlightMessagesRcv ?: 0)
                                .put("inFlightMessagesSnd", metrics.inFlightMessagesSnd ?: 0)
                                .put("found", true)
                            message.reply(response)
                        } else {
                            val response = JsonObject()
                                .put("clientId", requestedClientId)
                                .put("messagesIn", sessionMetrics.messagesIn.get().toDouble())
                                .put("messagesOut", sessionMetrics.messagesOut.get().toDouble())
                                .put("found", true)
                            message.reply(response)
                        }
                    }
                } else {
                    message.reply(JsonObject().put("found", false))
                }
            } else {
                message.fail(400, "Missing clientId header")
            }
        }

        // Individual session details handler - non-destructive
        vertx.eventBus().consumer<JsonObject>(EventBusAddresses.Node.sessionDetails(Monster.getClusterNodeId(vertx), "*")) { message ->
            val requestedClientId = message.headers().get("clientId")

            if (requestedClientId != null) {
                val clientDetails = getClientDetails(requestedClientId)
                val clientMetrics = getClientMetrics(requestedClientId)
                val clientStatus = getClientStatus(requestedClientId)

                if (clientDetails != null) {
                    val response = JsonObject()
                        .put("clientId", requestedClientId)
                        .put("nodeId", clientDetails.nodeId)
                        .put("clientAddress", clientDetails.clientAddress)
                        .put("cleanSession", clientDetails.cleanSession)
                        .put("sessionExpiryInterval", clientDetails.sessionExpiryInterval ?: 0)
                        .put("connected", clientStatus == ClientStatus.ONLINE)
                        .put("information", clientDetails.information)
                        .put("found", true)
                    message.reply(response)
                } else {
                    message.reply(JsonObject().put("found", false))
                }
            } else {
                message.fail(400, "Missing clientId header")
            }
        }

        val databaseBatchSize = Monster.getDatabaseBatchSize()
        subscriptionQueue.start(context, databaseBatchSize) { changes ->
            // Only the last change of a subscription counts, so the order of the two writes does not matter
            val (added, removed) = changes.associateBy { Pair(it.subscription.clientId, it.subscription.topicName) }.values
                .partition { it.isAdded }
            Future.all(
                if (added.isEmpty()) Future.succeededFuture() else sessionStore.addSubscriptions(added.map { it.subscription }),
                if (removed.isEmpty()) Future.succeededFuture() else sessionStore.delSubscriptions(removed.map { it.subscription })
            ).mapEmpty()
        }

        msgAddQueue.start(context, databaseBatchSize) { queued ->
            fun isDeleted(clientId: String, item: QueuedMessage) = (sessionDeletedSeq[clientId]?.first ?: 0L) >= item.seq
            val block = queued.mapNotNull { item ->
                val clientIds = if (sessionDeletedSeq.isEmpty()) item.clientIds
                    else item.clientIds.filterNot { isDeleted(it, item) }
                if (clientIds.isEmpty()) null else Pair(item.message, clientIds)
            }
            if (block.isEmpty()) {
                queued.forEach { it.receipt?.done() }
                return@start Future.succeededFuture<Void>()
            }
            val future = queueStore.enqueueMessages(block)
            if (isQueueShared) future.onSuccess {
                // Another node may have deleted a session during the write
                val late = queued.flatMap { item ->
                    item.clientIds.filter { isDeleted(it, item) }.map { Pair(it, item.message.messageUuid) }
                }
                if (late.isNotEmpty()) queueStore.removeMessages(late)
            }
            future.onSuccess { queued.forEach { it.receipt?.done() } }
            future.onComplete {
                // After DB write completes, send triggers to all affected clients
                val clientIds = block.flatMap { it.second }.toSet()
                clientIds.forEach { clientId ->
                    sendMessageAvailableTrigger(clientId)
                }
            }
            future
        }
        msgDelQueue.start(context, databaseBatchSize) { block ->
            queueStore.removeMessages(block).onSuccess {
                removalsWritten.addAndGet(block.size.toLong())
                completeRemovalWaiters()
            }
        }

        vertx.eventBus().consumer<String>(EventBusAddresses.Node.releaseClient(Monster.getClusterNodeId(vertx))) { message ->
            val clientId = message.body()
            val released = releaseClient(clientId)
            // The client can move on before the packet ids of its previous node have arrived here
            (packetIdRequests[clientId] ?: WRITTEN).onComplete {
                // Not removed, a newer connection to this node can need them. clientMoved does it later
                val stored = incomingQos2InFlight[clientId]?.toMap() ?: emptyMap()
                Future.join(listOf(released) + stored.values).onComplete {
                    val packetIds = stored.filterValues { it.succeeded() }.keys.joinToString(",")
                    message.reply(released.succeeded(), DeliveryOptions().addHeader(QOS2_PACKET_IDS_HEADER, packetIds))
                }
            }
        }

        // Subscribe to node-specific message address for targeted messages
        // Handles both individual BrokerMessage and bulk BulkNodeMessage
        vertx.eventBus().consumer<Any>(localNodeMessageAddress()) { message ->
            val scope = if (message.headers().contains(SESSIONS_QUEUED_HEADER)) QueueScope.NONE else QueueScope.LOCAL_CLIENTS
            when (val payload = message.body()) {
                is BrokerMessage -> {
                    messageBusIn.incrementAndGet()
                    logger.finest { "Received targeted message [${payload.topicName}] [${Utils.getCurrentFunctionName()}]" }
                    processMessageForLocalClients(payload, scope)
                }
                is BulkNodeMessage -> {
                    messageBusIn.addAndGet(payload.messages.size.toLong())
                    logger.finest { "Received bulk message with [${payload.messages.size}] messages [${Utils.getCurrentFunctionName()}]" }
                    payload.messages.forEach { brokerMessage ->
                        processMessageForLocalClients(brokerMessage, scope)
                    }
                }
                else -> {
                    logger.warning("Unknown message type in node consumer: ${payload?.javaClass?.simpleName} [${Utils.getCurrentFunctionName()}]")
                }
            }
        }

        // Subscribe to broadcast messages (e.g., system logs, metrics)
        vertx.eventBus().consumer<BrokerMessage>(EventBusAddresses.Cluster.BROADCAST) { message ->
            message.body()?.let { payload ->
                try {
                    // Process broadcast messages for local subscribers - no logging here to prevent loops
                    processMessageForLocalClients(payload)
                } catch (e: Exception) {
                    // Silently ignore errors to prevent logging loops
                }
            }
        }

        // Start bulk message flusher if enabled
        if (bulkMessagingEnabled) {
            logger.fine("Starting bulk message flusher with timeout=${bulkMessagingTimeoutMs}ms, bulkSize=$bulkMessagingBulkSize")
            bulkFlushTimerId = vertx.setPeriodic(bulkMessagingTimeoutMs) {
                flushBulkBuffers()
            }

            // Start periodic bulk messaging metrics publishing (every 1 second)
            bulkMessagingMetricsTimerId = vertx.setPeriodic(1_000) {
                publishBulkMessagingMetrics()
            }
        }

        // Start publish bulk processing if enabled
        if (publishBulkProcessingEnabled) {
            logger.fine("Starting publish bulk processor with timeout=${publishBulkTimeoutMs}ms, bulkSize=$publishBulkSize, workers=$publishWorkerThreads")

            // Initialize and start worker pool
            publishWorkerPool = PublishWorkerPool(vertx, this, publishWorkerThreads)
            publishWorkerPool!!.start()

            // Register shutdown hook for graceful worker shutdown
            Runtime.getRuntime().addShutdownHook(Thread({
                logger.fine("Shutdown hook: initiated, closing worker pool")
                try {
                    publishWorkerPool?.shutdown()
                    logger.fine("Shutdown hook: worker pool closed successfully")
                } catch (e: Exception) {
                    logger.severe("Shutdown hook: error closing worker pool: ${e.message}")
                }
            }, "SessionHandler-ShutdownHook"))

            // Start periodic batch flusher
            publishBatchFlushTimerId = vertx.setPeriodic(publishBulkTimeoutMs) {
                flushPublishBatch()
            }

            // Start periodic worker load logging and metrics publishing (every 1 second)
            publishWorkerLogTimerId = vertx.setPeriodic(1_000) {
                publishWorkerPool?.logWorkerLoad()
                val nodeName = Monster.getClusterNodeId(vertx)
                publishWorkerPool?.publishMetrics(nodeName)
            }
        }

        logger.fine("Loading all sessions and their subscriptions [${Utils.getCurrentFunctionName()}]")
        val clusterNodeIds = Monster.getClusterNodeIds(vertx).toSet()
        val f1 = sessionStore.iterateAllSessions { clientId, nodeId, wasConnected, cleanSession ->
            val localNodeId = Monster.getClusterNodeId(vertx)
            // The clients of a failed node are offline, even if its sessions are not cleaned up yet
            val connected = wasConnected && (nodeId == localNodeId || nodeId in clusterNodeIds)
            if (Monster.isClustered() && !cleanSession) persistentSessions.putLoaded(clientId, true)

            if (connected) {
                if (nodeId != localNodeId) {
                    // Client connected to another node - add to cluster mapping
                    clientNodeMapping.put(clientId, nodeId)
                    logger.finest { "Loaded connected client [${clientId}] on node [${nodeId}]" }
                } else {
                    // Client connected to this node but we're restarting - mark as paused for now
                    // It will reconnect and update the status properly
                    clientStatus[clientId] = ClientStatus.PAUSED
                    clientDetails[clientId] = ClientDetails(
                        nodeId = localNodeId,
                        clientAddress = null,
                        cleanSession = cleanSession,
                        sessionExpiryInterval = null,
                        information = null
                    )
                    logger.finest { "Loaded local client [${clientId}] as paused (node restart)" }
                }
            } else {
                // Client is offline
                if (!cleanSession) {
                    // Persistent session - mark as paused so messages can be queued
                    clientStatus[clientId] = ClientStatus.PAUSED
                    clientDetails[clientId] = ClientDetails(
                        nodeId = nodeId,
                        clientAddress = null,
                        cleanSession = false,
                        sessionExpiryInterval = null,
                        information = null
                    )
                    logger.finest { "Loaded offline persistent client [${clientId}]" }
                }
                // Clean sessions that are offline are ignored (will be cleaned up by purge)
            }
        }

        logger.fine("Loading all subscriptions [${Utils.getCurrentFunctionName()}]")
        val f2 = sessionStore.iterateSubscriptions { topicName, clientId, qos, noLocal, retainHandling, retainAsPublished, subscriptionId ->
            // Add to subscription manager (routes to exact or wildcard index)
            subscriptionManager.subscribe(clientId, topicName, qos, noLocal, retainAsPublished, subscriptionId)

            // Build topic-to-node mapping based on where client is located (cluster replication)
            val nodeId = clientNodeMapping.get(clientId) ?: Monster.getClusterNodeId(vertx)
            if (nodeId == Monster.getClusterNodeId(vertx)) topicNodeMapping.addToSet(topicName, nodeId)
            else topicNodeMapping.addToSetLocally(topicName, nodeId) // The other nodes know it already
            logger.finest { "Loaded subscription [${topicName}] for client [${clientId}] on node [${nodeId}] noLocal=$noLocal retainAsPublished=$retainAsPublished" }
        }

        // Start periodic cleanup of delivered messages (every 60 seconds)
        vertx.setPeriodic(60_000) {
            queueStore.purgeDeliveredMessages().onComplete { result ->
                if (result.succeeded()) {
                    val count = result.result()
                    if (count > 0) {
                        logger.fine("Purged $count delivered messages from queue [${Utils.getCurrentFunctionName()}]")
                    }
                } else {
                    logger.warning("Error purging delivered messages: ${result.cause()?.message} [${Utils.getCurrentFunctionName()}]")
                }
            }
        }

        // Start periodic cleanup of expired messages (every 60 seconds)
        vertx.setPeriodic(60_000) {
            queueStore.purgeExpiredMessages().onComplete { result ->
                if (result.succeeded()) {
                    val count = result.result()
                    if (count > 0) {
                        logger.fine("Purged $count expired messages from queue [${Utils.getCurrentFunctionName()}]")
                    }
                } else {
                    logger.warning("Error purging expired messages: ${result.cause()?.message} [${Utils.getCurrentFunctionName()}]")
                }
            }
        }

        fun startPeerLink(): Future<Void> = vertx.executeBlocking(Callable<Void> { peerLinkManager?.start(); null }, false)
            .recover { Future.failedFuture("Unable to start PeerLink: ${it.message}") }

        // Only subscribe to message bus if it's Kafka or Zenoh (external source)
        // Internal Vert.x message bus broadcast is no longer used - we use targeted messaging
        fun subscribeToExternalBus(): Future<Void> = if (messageBus.isExternalTransport) {
            logger.fine("Subscribing to external message bus [${messageBus.javaClass.simpleName}] [${Utils.getCurrentFunctionName()}]")
            messageBus.subscribeToMessageBus(::receiveFromExternalBus)
        } else {
            logger.fine("Skipping internal message bus subscription - using targeted messaging only [${Utils.getCurrentFunctionName()}]")
            Future.succeededFuture()
        }

        Future.all(f1, f2).onComplete { loaded ->
            context.runOnContext {
                // Not earlier: the persistent sessions would miss a message that arrives before they are loaded
                val ready = if (loaded.succeeded()) startPeerLink().compose { subscribeToExternalBus() } else Future.failedFuture(loaded.cause())
                ready.onComplete {
                    if (it.succeeded()) {
                        logger.fine("Session handler ready [${Utils.getCurrentFunctionName()}]")
                        startPromise.complete()
                    } else {
                        startPromise.fail(it.cause())
                    }
                }
            }
        }
    }

    fun getClientStatus(clientId: String): ClientStatus = clientStatus[clientId] ?: ClientStatus.UNKNOWN
    fun isConnected(clientId: String): Boolean = getClientStatus(clientId) == ClientStatus.ONLINE

    /** The node the client is or was last connected to, null if unknown or if that node has failed. */
    fun getClientNodeId(clientId: String): String? = clientNodeMapping.get(clientId)

    // Forcefully disconnect a client via command dispatch
    fun disconnectClient(clientId: String, reason: String? = null) {
        val payload = JsonObject().put(Const.COMMAND_KEY, Const.COMMAND_DISCONNECT)
        reason?.let { payload.put("Reason", it) }
        logger.warning("Disconnecting client [$clientId] via SessionHandler" + (reason?.let { ": $it" } ?: ""))
        vertx.eventBus().send(MqttClient.getCommandAddress(clientId), payload)
    }

    // Metrics tracking methods
    fun incrementMessagesIn(clientId: String) {
        clientMetrics[clientId]?.messagesIn?.incrementAndGet()
    }

    fun incrementMessagesOut(clientId: String) {
        clientMetrics[clientId]?.messagesOut?.incrementAndGet()
    }

    fun incrementMessagesDropped(clientId: String) {
        clientMetrics[clientId]?.messagesDropped?.incrementAndGet()
    }

    fun updateInFlightCounts(clientId: String, sndSize: Int, rcvSize: Int) {
        clientMetrics[clientId]?.let { metrics ->
            metrics.inFlightMessagesSnd.set(sndSize.toLong())
            metrics.inFlightMessagesRcv.set(rcvSize.toLong())
        }
    }

    // Timers that must outlive the connection are created on this verticle's context. A timer
    // created on the MqttClient verticle's context is cancelled by Vert.x when that verticle is
    // undeployed, which happens right after the connection is closed.
    private fun onSessionContext(action: () -> Unit) {
        val ctx = context
        if (ctx == null || io.vertx.core.Vertx.currentContext() == ctx) action() else ctx.runOnContext { action() }
    }

    fun scheduleSessionExpiry(clientId: String, expirySeconds: Long) {
        onSessionContext {
            cancelSessionExpiryTimer(clientId)
            val timerId = vertx.setTimer(expirySeconds * 1000) {
                sessionExpiryTimers.remove(clientId)
                if (getClientNodeId(clientId) != Monster.getClusterNodeId(vertx)) {
                    logger.fine { "Client [$clientId] Continued its session on another node, it does not expire here" }
                    return@setTimer
                }
                logger.info("Session expired for client [$clientId] after ${expirySeconds}s")
                // The session ends: a will still waiting for its Will Delay is published now (MQTT 5.0 §3.1.3.2.2)
                publishPendingWill(clientId)
                delClient(clientId)
            }
            sessionExpiryTimers[clientId] = timerId
        }
    }

    fun cancelSessionExpiry(clientId: String) {
        cancelSessionExpiryTimer(clientId)
    }

    private fun cancelSessionExpiryTimer(clientId: String) {
        sessionExpiryTimers.remove(clientId)?.let { timerId ->
            vertx.cancelTimer(timerId)
            logger.fine { "Cancelled session expiry timer for client [$clientId]" }
        }
    }

    // MQTT v5 Will Delay Interval: wills waiting to be published, by client id (MQTT 5.0 §3.1.3.2.2)
    private data class PendingWill(val timerId: Long, val message: BrokerMessage)
    private val pendingWills = ConcurrentHashMap<String, PendingWill>()

    /**
     * Publish the will message after the delay, unless a new connection for the session cancels it
     * before (cancelPendingWill) or the session ends earlier (publishPendingWill). A connection to
     * another node cancels it as well.
     *
     * @param nodeId the node the client was connected to, null if that node has failed
     */
    fun scheduleWill(
        clientId: String, message: BrokerMessage, delaySeconds: Long,
        nodeId: String? = Monster.getClusterNodeId(vertx)
    ) {
        onSessionContext {
            pendingWills.remove(clientId)?.let { vertx.cancelTimer(it.timerId) }
            val timerId = vertx.setTimer(delaySeconds * 1000) {
                val pending = pendingWills[clientId]
                if (pending != null && pending.message === message) {
                    pendingWills.remove(clientId)
                    val currentNodeId = clientNodeMapping.get(clientId)
                    if (currentNodeId != null && currentNodeId != nodeId) {
                        logger.info("Client [$clientId] Reconnected to node [$currentNodeId] within the Will Delay Interval - will message discarded")
                    } else {
                        logger.fine { "Will Delay of ${delaySeconds}s expired for client [$clientId] - publishing will message" }
                        publishMessage(message.copy(time = java.time.Instant.now()))
                    }
                }
            }
            pendingWills[clientId] = PendingWill(timerId, message)
        }
    }

    /** A new connection for the session was made before the Will Delay passed: the will is not sent [MQTT-3.1.3-9]. */
    fun cancelPendingWill(clientId: String) {
        onSessionContext {
            pendingWills.remove(clientId)?.let {
                vertx.cancelTimer(it.timerId)
                logger.info("Client [$clientId] Reconnected within the Will Delay Interval - will message discarded")
            }
        }
    }

    /** The session ended before the Will Delay passed: publish the will now. */
    fun publishPendingWill(clientId: String) {
        onSessionContext {
            pendingWills.remove(clientId)?.let {
                vertx.cancelTimer(it.timerId)
                logger.fine { "Session of client [$clientId] ended - publishing delayed will message" }
                publishMessage(it.message.copy(time = java.time.Instant.now()))
            }
        }
    }

    fun setActiveClientInstance(clientId: String, instanceId: String) {
        activeClientInstances[clientId] = instanceId
    }

    fun isActiveClientInstance(clientId: String, instanceId: String): Boolean {
        val current = activeClientInstances[clientId]
        return current == null || current == instanceId
    }

    fun clearActiveClientInstance(clientId: String, instanceId: String) {
        activeClientInstances.remove(clientId, instanceId)
    }

    /**
     * Publishes a QoS 1 or 2 message of a client. While it waits for the store, e.g. during a database outage, a client can
     * connect again and repeat it many times. It is not published again then.
     *
     * @return see [publishAndStore]
     */
    fun publishIncomingMessage(clientId: String, message: BrokerMessage): Future<Void> {
        if (message.isDup) waitingMessages[Pair(clientId, message.messageId)]?.takeIf { it.isSame(message) }?.let { return it.stored }
        val stored = publishAndStore(message)
        if (!stored.isComplete) {
            val key = Pair(clientId, message.messageId)
            val waiting = WaitingMessage(message, stored)
            waitingMessages[key] = waiting
            stored.onComplete { waitingMessages.remove(key, waiting) }
        }
        return stored
    }

    /**
     * Publishes a QoS 2 message when its PUBLISH arrives, and only once until its PUBREL (method B in MQTT 3.1.1, figure 4.3).
     * After the PUBREC, the client can therefore go on with any node.
     *
     * @return completes when the PUBREC can be sent, see [publishAndStore]
     */
    fun publishIncomingQos2Message(clientId: String, message: BrokerMessage): Future<Void> {
        val messageIds = incomingQos2InFlight.computeIfAbsent(clientId) { ConcurrentHashMap() }
        // Without DUP it is a new message of a client that has lost its state [MQTT-3.3.1-1]
        if (message.isDup) messageIds[message.messageId]?.let { return it }
        val stored = publishIncomingMessage(clientId, message)
        messageIds[message.messageId] = stored
        stored.onFailure { messageIds.remove(message.messageId, stored) }
        return stored
    }

    /** The PUBREL has arrived. Returns false if the message is not known. */
    fun completeIncomingQos2Message(clientId: String, messageId: Int): Boolean {
        incomingQos2InFlight[clientId]?.remove(messageId) ?: return false
        val completed = incomingQos2Completed.computeIfAbsent(clientId) { ConcurrentHashMap.newKeySet() }
        completed.add(messageId)
        if (completed.size > 1000) {
            completed.clear()
        }
        return true
    }

    fun isIncomingQos2Completed(clientId: String, messageId: Int): Boolean {
        return incomingQos2Completed[clientId]?.contains(messageId) == true
    }

    fun clearIncomingQos2State(clientId: String) {
        incomingQos2InFlight.remove(clientId)
        incomingQos2Completed.remove(clientId)
    }

    fun getClientMetrics(clientId: String): SessionMetrics? = clientMetrics[clientId]

    fun getAllClientMetrics(): Map<String, SessionMetrics> = clientMetrics.toMap()

    fun getAllClientMetricsAndReset(): Map<String, at.rocworks.extensions.graphql.SessionMetrics> {
        val currentTime = System.currentTimeMillis()
        return clientMetrics.mapValues { (clientId, sessionMetrics) ->
            val inCount = sessionMetrics.messagesIn.getAndSet(0)
            val outCount = sessionMetrics.messagesOut.getAndSet(0)
            
            // Calculate duration since last reset
            val duration = (currentTime - sessionMetrics.lastResetTime) / 1000.0 // seconds
            val inRate = if (duration > 0) kotlin.math.round(inCount / duration) else 0.0
            val outRate = if (duration > 0) kotlin.math.round(outCount / duration) else 0.0
            
            // Debug logging to understand rate calculation
            logger.fine { "Client [$clientId]: inCount=$inCount, outCount=$outCount, duration=$duration, inRate=$inRate, outRate=$outRate" }
            
            // Update last reset time
            sessionMetrics.lastResetTime = currentTime
            
            at.rocworks.extensions.graphql.SessionMetrics(
                messagesIn = inRate,
                messagesOut = outRate,
                timestamp = at.rocworks.extensions.graphql.TimestampConverter.currentTimeIsoString()
            )
        }
    }

    fun getClientMetricsWithRate(clientId: String): at.rocworks.extensions.graphql.SessionMetrics? {
        val sessionMetrics = clientMetrics[clientId] ?: return null
        val currentTime = System.currentTimeMillis()
        
        // Get counts without resetting (for individual client queries)
        val inCount = sessionMetrics.messagesIn.get()
        val outCount = sessionMetrics.messagesOut.get()
        
        // Calculate duration since last reset
        val duration = (currentTime - sessionMetrics.lastResetTime) / 1000.0 // seconds
        val inRate = if (duration > 0) kotlin.math.round(inCount / duration) else 0.0
        val outRate = if (duration > 0) kotlin.math.round(outCount / duration) else 0.0
        
        return at.rocworks.extensions.graphql.SessionMetrics(
            messagesIn = inRate,
            messagesOut = outRate,
            timestamp = at.rocworks.extensions.graphql.TimestampConverter.currentTimeIsoString()
        )
    }

    fun getClientMetricsWithStats(clientId: String): Future<at.rocworks.extensions.graphql.SessionMetrics> {
        val promise = Promise.promise<at.rocworks.extensions.graphql.SessionMetrics>()
        val metrics = clientMetrics[clientId]
        if (metrics == null) {
            promise.complete(at.rocworks.extensions.graphql.SessionMetrics(0.0, 0.0, at.rocworks.extensions.graphql.TimestampConverter.currentTimeIsoString()))
            return promise.future()
        }
        
        val currentTime = System.currentTimeMillis()
        val inCount = metrics.messagesIn.get()
        val outCount = metrics.messagesOut.get()
        
        val duration = (currentTime - metrics.lastResetTime) / 1000.0 // seconds
        val inRate = if (duration > 0) kotlin.math.round(inCount / duration) else 0.0
        val outRate = if (duration > 0) kotlin.math.round(outCount / duration) else 0.0
        
        val statsRequest = JsonObject().put(Const.COMMAND_KEY, Const.COMMAND_STATISTICS)
        vertx.eventBus().request<JsonObject>(
            MqttClient.getCommandAddress(clientId),
            statsRequest,
            io.vertx.core.eventbus.DeliveryOptions().setSendTimeout(100)
        ).onComplete { statsResult ->
            if (statsResult.succeeded()) {
                val stats = statsResult.result().body()
                promise.complete(at.rocworks.extensions.graphql.SessionMetrics(
                    messagesIn = inRate,
                    messagesOut = outRate,
                    timestamp = at.rocworks.extensions.graphql.TimestampConverter.currentTimeIsoString(),
                    connected = stats.getBoolean("connected", false),
                    lastPing = stats.getString("lastPing", ""),
                    inFlightMessagesRcv = metrics.inFlightMessagesRcv.get().toInt(),
                    inFlightMessagesSnd = metrics.inFlightMessagesSnd.get().toInt()
                ))
            } else {
                val isOnline = getClientStatus(clientId) == ClientStatus.ONLINE
                promise.complete(at.rocworks.extensions.graphql.SessionMetrics(
                    messagesIn = inRate,
                    messagesOut = outRate,
                    timestamp = at.rocworks.extensions.graphql.TimestampConverter.currentTimeIsoString(),
                    connected = isOnline,
                    lastPing = null,
                    inFlightMessagesRcv = metrics.inFlightMessagesRcv.get().toInt(),
                    inFlightMessagesSnd = metrics.inFlightMessagesSnd.get().toInt()
                ))
            }
        }
        return promise.future()
    }

    fun getClientDetails(clientId: String): ClientDetails? = clientDetails[clientId]

    /**
     * PeerLink interest class of a subscription owner (plan-peerlink-interest-routing 5.2); null means
     * the owner's filters are not announced. Network clients are PER when persistent (MQTT 5: session
     * expiry interval, MQTT 3.1.1 and restored offline sessions: never expires), otherwise VOL. Clients
     * without session details are internal clients or message listeners: VOL, with the bus listeners
     * (graphql-*) gated by Receive.Bus and the bridge outbound clients (mqttclient-*) by
     * Receive.BridgeOutbound.
     */
    fun peerLinkInterestClass(clientId: String): at.rocworks.peerlink.InterestClass? {
        val details = clientDetails[clientId]
        if (details == null) {
            if (clientId.startsWith("graphql-") && !peerLinkReceiveBus) return null
            if (clientId.startsWith("mqttclient-") && !peerLinkReceiveBridgeOutbound) return null
            return at.rocworks.peerlink.InterestClass.VOL
        }
        if (details.cleanSession) return at.rocworks.peerlink.InterestClass.VOL
        val info = details.information?.let { try { JsonObject(it) } catch (e: Exception) { null } }
        val expiry = if (info?.getInteger("ProtocolVersion") == 5) {
            info.getValue("sessionExpiryInterval")?.let { (it as? Number)?.toLong()?.and(0xFFFFFFFFL) }
                ?: at.rocworks.peerlink.wire.InterestExpiryNever
        } else {
            at.rocworks.peerlink.wire.InterestExpiryNever
        }
        return at.rocworks.peerlink.InterestClass(at.rocworks.peerlink.wire.InterestPer, expiry)
    }

    /** Sets the observer of local subscription changes (PeerLink interest tracker). */
    fun setSubscriptionObserver(o: at.rocworks.data.SubscriptionObserver?) = subscriptionManager.setObserver(o)

    /** Reports every current subscription to o as added (subscriptions restored before o was set). */
    fun replaySubscriptions(o: at.rocworks.data.SubscriptionObserver) =
        subscriptionManager.forEachSubscription { clientId, filter -> o.added(clientId, filter) }

    /**
     * Get the MQTT protocol version for a client (4 for v3.1.1, 5 for v5.0)
     * Returns null if client not found
     */
    fun getProtocolVersion(clientId: String): Int? {
        return clientDetails[clientId]?.information?.let { jsonString ->
            try {
                JsonObject(jsonString).getInteger("ProtocolVersion")
            } catch (e: Exception) {
                null
            }
        }
    }

    /**
     * Get MQTT v5 session properties for a client from clientDetails
     * This extracts receiveMaximum, maximumPacketSize, and topicAliasMaximum
     * Returns null values for properties not available (v3.1.1 clients or not set)
     */
    fun getSessionV5Properties(clientId: String): Triple<Int?, Int?, Int?>? {
        return clientDetails[clientId]?.information?.let { jsonString ->
            try {
                val info = JsonObject(jsonString)
                Triple(
                    info.getInteger("ReceiveMaximum"),
                    info.getInteger("MaximumPacketSize"),
                    info.getInteger("TopicAliasMaximum")
                )
            } catch (e: Exception) {
                null
            }
        }
    }

    /**
     * Check if a client should have persistent message storage.
     * Only clients with non-clean sessions should have messages queued.
     * Clean sessions should not persist any messages.
     */
    private fun shouldPersistMessagesForClient(clientId: String): Boolean {
        val details = clientDetails[clientId]
        // Only persist if cleanSession is false (i.e., persistent session)
        return details != null && !details.cleanSession
    }

    // A persistent session has its messages in the queue store in every state of the connection. In
    // the buffer they would be lost when the connection closes again or the broker stops.
    private fun isBufferedWhileConnecting(clientId: String): Boolean =
        clientStatus[clientId] == ClientStatus.CREATED && !shouldPersistMessagesForClient(clientId)

    /**
     * With a shared queue, the node that receives a message from its publisher queues it for all
     * persistent sessions. The nodes do not have to agree on which of them is responsible for a
     * client, so nothing is lost or queued twice while the client moves to another node, after its
     * node has failed or when no node has seen it since a restart.
     */
    private fun queuedByPublisher(clientId: String, effectiveQos: Int): Boolean =
        effectiveQos > 0 && isQueueShared && persistentSessions.containsKey(clientId)

    /** Queue messages for sessions on any node. The trigger after the write reaches their client. */
    private fun queueForSessions(messages: List<BrokerMessage>, sessions: List<Pair<String, Int>>) {
        sessions.forEach { (clientId, subscriptionQos) ->
            messages.forEach { msg ->
                if (msg.peer == null || peerLinkReceiveQueue || clientStatus[clientId] == ClientStatus.ONLINE) {
                    val effectiveQos = minOf(subscriptionQos, msg.qosLevel)
                    enqueueMessage(msg.cloneForSubscriber(effectiveQos, effectiveRetain(clientId, msg)), listOf(clientId))
                }
            }
        }
    }

    fun getSessionCount(): Int = clientMetrics.size

    fun getTopicIndexSize(): Int {
        val stats = subscriptionManager.getStats()
        return stats.totalExactSubscriptions + stats.totalWildcardSubscriptions
    }

    fun getClientNodeMappingSize(): Int = clientNodeMapping.size()

    fun getTopicNodeMappingSize(): Int = topicNodeMapping.size()

    fun getMessageBusOutCount(): Long = messageBusOut.get()

    fun getMessageBusInCount(): Long = messageBusIn.get()

    /**
     * Register a message listener for external subscribers (e.g., GraphQL subscriptions).
     * Creates virtual MQTT subscriptions so messages are routed correctly in clustered environments.
     * The listener will receive all messages matching the specified topic filters.
     *
     * @param listenerId Unique identifier for this listener
     * @param topicFilters List of MQTT topic filters (supports + and # wildcards)
     * @param callback Function called for each matching message
     */
    fun registerMessageListener(
        listenerId: String,
        topicFilters: List<String>,
        callback: (BrokerMessage) -> Unit
    ) {
        messageListeners[listenerId] = Pair(topicFilters, callback)
        graphqlListenerTopics[listenerId] = topicFilters

        // Create virtual MQTT subscriptions for cluster-aware routing
        // This ensures that in clustered environments, messages published on other nodes
        // are routed to this node where the GraphQL subscriber is listening
        val virtualClientId = "graphql-$listenerId"
        topicFilters.forEach { topicFilter ->
            val subscription = MqttSubscription(
                clientId = virtualClientId,
                topicName = topicFilter,
                qos = io.netty.handler.codec.mqtt.MqttQoS.AT_LEAST_ONCE
            )
            // This publishes to subscriptionAddAddress which is consumed by all nodes,
            // updating their topicNodeMapping so they know where to route messages
            addSubscription(subscription)
        }

        logger.fine { "Registered message listener [$listenerId] for topic filters: $topicFilters" }
    }

    /**
     * Unregister a previously registered message listener and clean up virtual subscriptions.
     *
     * @param listenerId The listener to remove
     */
    fun unregisterMessageListener(listenerId: String) {
        messageListeners.remove(listenerId)

        // Remove virtual MQTT subscriptions
        val topicFilters = graphqlListenerTopics.remove(listenerId) ?: return
        val virtualClientId = "graphql-$listenerId"

        topicFilters.forEach { topicName ->
            val subscription = MqttSubscription(
                clientId = virtualClientId,
                topicName = topicName,
                qos = io.netty.handler.codec.mqtt.MqttQoS.AT_LEAST_ONCE
            )
            // This publishes to subscriptionDelAddress which is consumed by all nodes,
            // cleaning up their topicNodeMapping
            delSubscription(subscription)
        }

        logger.fine { "Unregistered message listener [$listenerId]" }
    }

    fun setClient(clientId: String, cleanSession: Boolean, information: JsonObject): Future<Void> =
        setClient(clientId, cleanSession, information) { Future.succeededFuture() }

    /** @param lastWill published by another node when this one fails while the client is connected */
    fun setClient(clientId: String, cleanSession: Boolean, information: JsonObject, lastWill: BrokerMessage?): Future<Void> =
        setClient(clientId, cleanSession, information) { sessionStore.setLastWill(clientId, lastWill) }

    private fun setClient(
        clientId: String, cleanSession: Boolean, information: JsonObject, sessionStored: () -> Future<Void>
    ): Future<Void> {
        logger.fine { "Set client [$clientId] clean session [$cleanSession] information [$information]" }

        // Initialize metrics and client details
        clientMetrics[clientId] = SessionMetrics()
        val nodeId = Monster.getClusterNodeId(vertx)
        clientDetails[clientId] = ClientDetails(
            nodeId = nodeId,
            clientAddress = information.getString("RemoteAddress"),
            cleanSession = cleanSession,
            sessionExpiryInterval = information.getInteger("sessionExpiryInterval"),
            information = information.encode()
        )

        // Before the client can subscribe, so that every node knows it with the subscription
        if (Monster.isClustered()) {
            if (cleanSession) persistentSessions.remove(clientId) else persistentSessions.put(clientId, true)
        }
        val previousNodeId = moveClientToNode(clientId, nodeId)

        val details = clientDetails[clientId]
        val f1 = storeSession(clientId) { retrying ->
            when {
                !retrying -> sessionStore.setClient(clientId, nodeId, cleanSession, true, information).compose { sessionStored() }
                // Deleted, connected to another node, or connected again
                clientNodeMapping.get(clientId) != nodeId || clientDetails[clientId] !== details -> Future.succeededFuture()
                else -> sessionStore.setClient(
                    clientId, nodeId, cleanSession, getClientStatus(clientId) != ClientStatus.PAUSED, information
                ).compose { sessionStored() }
            }
        }
        val f2 = if (cleanSession) {
            queueStore.deleteClientMessages(clientId)
        } else {
            Future.succeededFuture<Void>()
        }
        val hasMoved = previousNodeId != null && previousNodeId != nodeId
        // From an earlier connection to this node, the client can use these packet ids for other messages meanwhile.
        // The previous node is null if it has failed or the session was deleted there
        if (previousNodeId != nodeId) incomingQos2InFlight.remove(clientId)
        val f0 = if (isQueueShared && !cleanSession && previousNodeId != null && hasMoved) {
            // The other node may be down, or have an older version that does not know this request
            val address = EventBusAddresses.Node.releaseClient(previousNodeId)
            val released = vertx.eventBus().request<Boolean>(address, clientId, DeliveryOptions().setSendTimeout(RELEASE_CLIENT_TIMEOUT_MS))
                .onSuccess { reply ->
                    // Messages it has passed on already, the client can send them again
                    val packetIds = reply.headers().get(QOS2_PACKET_IDS_HEADER)?.split(',')?.mapNotNull { it.toIntOrNull() }
                    if (!packetIds.isNullOrEmpty()) incomingQos2InFlight.computeIfAbsent(clientId) { ConcurrentHashMap() }
                        .putAll(packetIds.associateWith { WRITTEN })
                }
                .mapEmpty<Void>().recover { Future.succeededFuture() }
            packetIdRequests[clientId] = released
            released.onComplete { packetIdRequests.remove(clientId, released) }
        } else {
            Future.succeededFuture<Void>()
        }
        val fCombined = Future.all(f0, f1, f2).mapEmpty<Void>()
        return Future.all(fCombined, setClientStatus(clientId, ClientStatus.CREATED)).mapEmpty()
    }

    /**
     * The client can work without its session in the database, so it does not wait while the database is
     * not available. But the session has to be stored later, the other nodes need it when this node fails.
     */
    private fun storeSession(clientId: String, retrying: Boolean = false, store: (retrying: Boolean) -> Future<Void>): Future<Void> =
        store(retrying).recover { error ->
            logger.warning("Client [$clientId] Could not store the session, trying again in [$DATABASE_RETRY_MS] ms: ${error.message}")
            vertx.setTimer(DATABASE_RETRY_MS) { storeSession(clientId, true, store) }
            Future.succeededFuture()
        }

    /**
     * Every node has to know the status. In a cluster the result does not wait for the other nodes,
     * because one of them may just have failed. The updates of a client arrive in their order.
     */
    private fun setClientStatus(clientId: String, status: ClientStatus): Future<Void> {
        val payload = JsonObject().put("ClientId", clientId).put("Status", status)
        if (Monster.isClustered()) {
            vertx.eventBus().publish(clientStatusAddress, payload)
            return Future.succeededFuture()
        }
        return vertx.eventBus().request<Boolean>(clientStatusAddress, payload).mapEmpty()
    }

    /**
     * Map a client to this node. A persistent session keeps its subscriptions when the client
     * connects to another node, so their topic routing has to follow. Otherwise the other nodes
     * would not forward messages to this one until the client subscribes again.
     *
     * @return the node the client was mapped to before
     */
    private fun moveClientToNode(clientId: String, nodeId: String): String? {
        val topicFilters = if (Monster.isClustered()) subscriptionManager.getSubscriptions(clientId) else emptySet()
        // Add the new route now, the previous node removes its own route later. So there is always at least one.
        topicFilters.forEach { topicNodeMapping.addToSet(it, nodeId) }
        val previousNodeId = clientNodeMapping.put(clientId, nodeId)
        // Until now the client did not count as one of this node. So its route can have been removed together with
        // the last other subscription, or a subscription can have arrived that was not in the list above.
        if (Monster.isClustered()) subscriptionManager.getSubscriptions(clientId).forEach {
            if (topicNodeMapping.getSet(it)?.contains(nodeId) != true) topicNodeMapping.addToSet(it, nodeId)
        }
        if (previousNodeId != null && previousNodeId != nodeId) {
            // That node knows better whether other clients there still need its routes
            vertx.eventBus().publish(EventBusAddresses.Node.clientMoved(previousNodeId), clientId)
            logger.fine { "Moved client [$clientId] with [${topicFilters.size}] subscriptions from node [$previousNodeId] to node [$nodeId]" }
        }
        return previousNodeId
    }

    /**
     * The client connects to another node. That node must not read the queue before this one has
     * written which messages are acknowledged or sent, it would deliver them as new messages.
     */
    private fun releaseClient(clientId: String): Future<Void> {
        val written = Promise.promise<Void>()
        removalWaiters.add(Pair(removalsAdded.get(), written))
        completeRemovalWaiters()
        // Writes the buffered delivery states first
        return written.future().compose { queueStore.resetInFlightMessages(clientId) }
    }

    private fun completeRemovalWaiters() {
        removalWaiters.removeIf { (count, promise) ->
            (removalsWritten.get() >= count).also { if (it) promise.tryComplete() }
        }
    }

    fun onlineClient(clientId: String): Future<Void> {
        peerLinkManager?.recordSessionEstablished(clientId)
        return setClientStatus(clientId, ClientStatus.ONLINE)
    }

    fun pauseClient(clientId: String): Future<Void> =
        Future.all(sessionStore.setConnected(clientId, Monster.getClusterNodeId(vertx), false), setClientStatus(clientId, ClientStatus.PAUSED)).mapEmpty()

    /** Messages still waiting for the batch writer belong to the deleted session. */
    private fun dropMessagesWaitingForQueue(clientId: String) {
        val now = System.currentTimeMillis()
        sessionDeletedSeq[clientId] = Pair(queueSeq.incrementAndGet(), now)
        if (sessionDeletedSeq.size > 1000) {
            sessionDeletedSeq.entries.removeIf { now - it.value.second > 60_000 }
        }
    }

    fun delClient(clientId: String): Future<Void> {
        dropMessagesWaitingForQueue(clientId)

        // Clean up session expiry timers, QoS 2 state, and active client instances
        cancelSessionExpiry(clientId)
        clearIncomingQos2State(clientId)
        activeClientInstances.remove(clientId)

        // Clean up metrics and client details
        clientMetrics.remove(clientId)
        val clientDetail = clientDetails.remove(clientId)

        // Remove client from node mapping using replicator
        clientNodeMapping.remove(clientId)
        persistentSessions.remove(clientId)

        // Stop routing to the deleted session right away. The store delete below reports the
        // subscriptions only after the database round trip, and messages routed meanwhile would be
        // delivered to the new (clean) session ([MQTT-3.1.2-4], [MQTT-3.1.2-6]). The callback still
        // runs applySubscriptionDeleted for the topic-node mapping and the cluster events.
        subscriptionManager.disconnectClient(clientId)

        val payload = JsonObject().put("ClientId", clientId).put("Status", ClientStatus.DELETE)
        vertx.eventBus().publish(clientStatusAddress, payload)
        val f1 = sessionStore.delClient(clientId) { subscription ->
            logger.finest { "Delete subscription [$subscription]" }
            applySubscriptionDeleted(subscription)
            publishSubscriptionEvent(subscriptionDelAddress, subscription)
        }
        val f2 = queueStore.deleteClientMessages(clientId)
        return Future.all(f1, f2).mapEmpty()
    }

    fun isPresent(clientId: String): Future<Boolean> = sessionStore.isPresent(clientId)

    /**
     * MQTT v5 Subscription Identifiers of the client's subscriptions matching the topic,
     * added to every PUBLISH sent to the client (MQTT 5.0 §3.3.4).
     */
    fun getSubscriptionIdentifiers(clientId: String, topicName: String): List<Int> =
        subscriptionManager.getSubscriptionIdentifiers(clientId, topicName)

    private fun applySubscriptionAdded(subscription: MqttSubscription, originNodeId: String? = null) {
        subscriptionManager.subscribe(
            subscription.clientId,
            subscription.topicName,
            subscription.qos.value(),
            subscription.noLocal,
            subscription.retainAsPublished,
            subscription.subscriptionId
        )

        // A node sends only routes to itself, because it knows its own clients best. An event of another node
        // matters here only if the client has moved to this node in the meantime.
        val localNodeId = Monster.getClusterNodeId(vertx)
        val nodeId = clientNodeMapping.get(subscription.clientId) ?: originNodeId ?: localNodeId
        if (originNodeId == null || nodeId == localNodeId) {
            topicNodeMapping.addToSet(subscription.topicName, nodeId)
            logger.finest { "Added topic subscription [${subscription.topicName}] for node [${nodeId}] retainAsPublished=${subscription.retainAsPublished}" }
        }
    }

    /** Every node calls this and checks whether it still needs its own route. */
    private fun applySubscriptionDeleted(subscription: MqttSubscription) {
        subscriptionManager.unsubscribe(subscription.clientId, subscription.topicName)
        removeOwnRouteIfUnused(subscription.topicName)
    }

    /** Stop routing a topic filter to this node when none of its clients and listeners is subscribed to it. */
    private fun removeOwnRouteIfUnused(topicFilter: String) {
        val localNodeId = Monster.getClusterNodeId(vertx)
        // A listener can have the same id on several nodes, then its subscription is gone when one of them stops it
        fun isUsed() = graphqlListenerTopics.values.any { topicFilter in it } ||
            subscriptionManager.findAllSubscribers(topicFilter)
                .any { (clientId, _) -> (clientNodeMapping.get(clientId) ?: localNodeId) == localNodeId }

        if (!isUsed()) {
            topicNodeMapping.removeFromSet(topicFilter, localNodeId)
            logger.finest { "Removed topic subscription [$topicFilter] for node [$localNodeId]" }
            // A client can have subscribed between the check and the removal
            if (isUsed()) topicNodeMapping.addToSet(topicFilter, localNodeId)
        }
    }

    private fun publishSubscriptionEvent(address: String, subscription: MqttSubscription) {
        val nodeId = Monster.getClusterNodeId(vertx)
        val options = DeliveryOptions().addHeader(SUBSCRIPTION_ORIGIN_NODE_HEADER, nodeId)
        vertx.eventBus().publish(address, subscription, options)
    }

    private fun enqueueMessage(message: BrokerMessage, clientIds: List<String>) {
        // A live copy already delivered as retained message is not queued again
        val targets = if (retainedDeliveryWindows.isEmpty()) clientIds else clientIds.filter { clientId ->
            var keep = false
            withLiveTopic(clientId, message) { keep = true }
            keep
        }
        if (targets.isEmpty()) return
        if (enqueueMessages) {
            try {
                val rows = (WriteQueue.MAX_BATCH_BYTES / rowSize(message)).toInt().coerceAtLeast(1)
                targets.chunked(rows).forEach {
                    message.receipt?.addWrite()
                    // A publisher that waits for the write stops when the queue is full, so its message is not rejected
                    msgAddQueue.add(QueuedMessage(message, it, queueSeq.incrementAndGet()), isForced = message.receipt != null)
                }
            } catch (e: IllegalStateException) {
                logger.severe("CRITICAL: Message queue overflow! Queue is full (${msgAddQueue.size}/${msgAddQueue.capacityLabel}). Message [${message.topicName}] to ${targets.size} clients will be LOST. Increase 'Queues.MessageQueueSize' in config.yaml or set it to 0 for an unbounded queue")
            }
        }
    }

    val isMessageQueueFull: Boolean get() = msgAddQueue.isFull

    fun dequeueMessages(clientId: String, callback: (BrokerMessage)->Boolean) = queueStore.dequeueMessages(clientId, callback)

    fun removeMessage(clientId: String, messageUuid: String) {
        try {
            msgDelQueue.add(Pair(clientId, messageUuid))
            removalsAdded.incrementAndGet()
        } catch (e: IllegalStateException) {
            logger.severe("CRITICAL: Message delete queue overflow! Queue is full (${msgDelQueue.size}/${msgDelQueue.capacityLabel}). Message removal for client [${clientId}] msg [${messageUuid}] will be LOST. Increase 'Queues.MessageQueueSize' in config.yaml or set it to 0 for an unbounded queue")
        }
    }

    // Status-based message tracking methods
    fun markMessageDelivered(clientId: String, messageUuid: String) = queueStore.markMessageDelivered(clientId, messageUuid)
    fun resetInFlightMessages(clientId: String) = queueStore.resetInFlightMessages(clientId)
    fun updateDeliveryState(clientId: String, messageUuid: String, packetId: Int, stage: Int) =
        queueStore.updateDeliveryState(at.rocworks.stores.DeliveryState(clientId, messageUuid, packetId, stage))
    fun markMessagesInFlight(clientId: String, messageUuids: List<String>) = queueStore.markMessagesInFlight(clientId, messageUuids)
    fun markMessageInFlight(clientId: String, messageUuid: String) = queueStore.markMessageInFlight(clientId, messageUuid)
    fun fetchNextPendingMessage(clientId: String) = queueStore.fetchNextPendingMessage(clientId)
    fun fetchPendingMessages(clientId: String, limit: Int) = queueStore.fetchPendingMessages(clientId, limit)
    fun fetchAndLockPendingMessages(clientId: String, limit: Int) = queueStore.fetchAndLockPendingMessages(clientId, limit)

    /**
     * Send a trigger to the client indicating that a message is available in the queue.
     * This is used for queue-first delivery of QoS 1+ messages to persistent session clients.
     * The trigger is cluster-aware, sending to all nodes in a clustered environment.
     */
    fun sendMessageAvailableTrigger(clientId: String) {
        val address = EventBusAddresses.Client.queueTrigger(clientId)
        if (Monster.isClustered()) {
            // Publish to all nodes - the client handler is only on one node
            vertx.eventBus().publish(address, clientId)
        } else {
            vertx.eventBus().send(address, clientId)
        }
        logger.finest { "Sent message available trigger for client [$clientId] [${Utils.getCurrentFunctionName()}]" }
    }

    private fun addSubscription(subscription: MqttSubscription) {
        applySubscriptionAdded(subscription)
        publishSubscriptionEvent(subscriptionAddAddress, subscription)
        try {
            subscriptionQueue.add(SubscriptionChange(subscription, true))
        } catch (e: IllegalStateException) {
            logger.severe("CRITICAL: Subscription queue overflow! Queue is full (${subscriptionQueue.size}/${subscriptionQueue.capacityLabel}). Client [${subscription.clientId}] subscription to [${subscription.topicName}] will be LOST. Increase 'Queues.SubscriptionQueueSize' in config.yaml or set it to 0 for an unbounded queue")
        }
    }

    private fun delSubscription(subscription: MqttSubscription) {
        applySubscriptionDeleted(subscription)
        publishSubscriptionEvent(subscriptionDelAddress, subscription)
        try {
            subscriptionQueue.add(SubscriptionChange(subscription, false))
        } catch (e: IllegalStateException) {
            logger.severe("CRITICAL: Subscription queue overflow! Queue is full (${subscriptionQueue.size}/${subscriptionQueue.capacityLabel}). Client [${subscription.clientId}] unsubscription from [${subscription.topicName}] will be LOST. Increase 'Queues.SubscriptionQueueSize' in config.yaml or set it to 0 for an unbounded queue")
        }
    }

    private fun findClients(topicName: String): Set<Pair<String, Int>> {
        // Uses dual-index: O(1) for exact + O(depth) for wildcards
        val result = subscriptionManager.findAllSubscribers(topicName).toSet()
        return result
    }
    
    /**
     * Find clients for a topic, filtering out those with noLocal subscription if sender matches.
     * MQTT v5: noLocal option prevents clients from receiving messages they published themselves.
     * 
     * @param topicName Published topic name
     * @param senderId Original publisher's clientId (or null if not tracked)
     * @return Set of (clientId, subscriptionQoS) pairs, filtered for noLocal
     */
    private fun findClientsFiltered(topicName: String, senderId: String?): Set<Pair<String, Int>> {
        val allClients = findClients(topicName)
        if (senderId == null) {
            return allClients
        }
        
        // Filter out sender if they have noLocal subscription for this topic
        val filtered = allClients.filterTo(mutableSetOf()) { (clientId, _) ->
            val hasNoLocal = subscriptionManager.hasNoLocalSubscription(clientId, topicName)
            clientId != senderId || !hasNoLocal
        }
        return filtered
    }

    fun purgeSessions() = sessionStore.purgeSessions()

    fun purgeQueuedMessages() = queueStore.purgeQueuedMessages()
    fun deleteClientMessages(clientId: String) = queueStore.deleteClientMessages(clientId)

    /** A client that was connected to a node when it failed. */
    private class LostClient(val clientId: String, val cleanSession: Boolean, val lastWill: BrokerMessage?, val willDelay: Long)

    /** Every node calls this when another node has failed. Its clients and topics get no messages forwarded any more. */
    fun handleNodeFailure(deadNodeId: String) {
        clientNodeMapping.removeValueLocally(deadNodeId)
        topicNodeMapping.removeValueFromAllSets(deadNodeId)
        logger.info("Removed clients and topics of failed node [$deadNodeId]")
    }

    /** Nodes that still have connected sessions in the database, but are not part of the cluster. */
    fun findFailedNodes(): Future<Set<String>> {
        val nodes = HashSet<String>()
        return retry("find sessions of failed nodes") {
            sessionStore.iterateConnectedClients { _, nodeId -> nodes.add(nodeId) }
        }.map { nodes - Monster.getClusterNodeIds(vertx).toSet() - "" }
    }

    /** Repeat a step of the clean-up until the database is available again. */
    private fun retry(name: String, stop: () -> Boolean = { false }, step: () -> Future<Void>): Future<Void> =
        step().recover { error ->
            if (stop()) return@recover Future.failedFuture(error)
            logger.warning("Could not $name, trying again in [$DATABASE_RETRY_MS] ms: ${error.message}")
            val next = Promise.promise<Void>()
            vertx.setTimer(DATABASE_RETRY_MS) { retry(name, stop, step).onComplete(next) }
            next.future()
        }

    /**
     * Only one node calls this, after [handleNodeFailure]: publish the last wills of the clients that
     * were connected to the failed node, and end or pause their sessions. Clients that have connected
     * to another node in the meantime are left alone.
     */
    fun cleanUpFailedNode(deadNodeId: String): Future<Void> =
        // One after the other, so that the second one finds no wills that are published already
        nodeCleanUps.compute(deadNodeId) { _, running ->
            (running ?: Future.succeededFuture()).recover { Future.succeededFuture() }.compose { endSessionsOfNode(deadNodeId) }
        }!!
    private val nodeCleanUps = ConcurrentHashMap<String, Future<Void>>()

    private fun endSessionsOfNode(deadNodeId: String): Future<Void> {
        val clients = ArrayList<LostClient>()
        val isBack = { deadNodeId in Monster.getClusterNodeIds(vertx) }
        return retry("read clients of failed node [$deadNodeId]", isBack) {
            clients.clear()
            sessionStore.iterateNodeClients(deadNodeId) { clientId, cleanSession, lastWill, willDelay ->
                clients.add(LostClient(clientId, cleanSession, lastWill, willDelay))
            }
        }.compose {
            logger.info("Failed node [$deadNodeId] had [${clients.size}] connected clients")
            // All wills first, changing the sessions takes longer
            clients.forEach { client ->
                if (client.lastWill != null && !hasReconnected(client.clientId, deadNodeId)) {
                    if (client.willDelay > 0) scheduleWill(client.clientId, client.lastWill, client.willDelay, null)
                    else publishMessage(client.lastWill)
                }
            }
            // In one step for many clients, so that a client that connects meanwhile does not wait long
            clients.chunked(LOST_SESSIONS_BATCH).fold(Future.succeededFuture<Void>()) { previous, batch ->
                previous.compose {
                    var lost = batch
                    retry("end sessions of failed node [$deadNodeId]", isBack) {
                        lost = batch.filterNot { hasReconnected(it.clientId, deadNodeId) }
                        sessionStore.endNodeSessions(deadNodeId, lost.map { it.clientId })
                    }.onSuccess {
                        val (clean, persistent) = lost.partition { it.cleanSession }
                        vertx.eventBus().publish(EventBusAddresses.Cluster.SESSIONS_LOST, JsonObject()
                            .put("NodeId", deadNodeId)
                            .put("Clean", JsonArray(clean.map { it.clientId }))
                            .put("Persistent", JsonArray(persistent.map { it.clientId })))
                    }
                }
            }
        }
    }

    /** The sessions of a failed node have ended. A client that has connected again has a new session. */
    private fun sessionsLost(event: JsonObject) {
        val deadNodeId = event.getString("NodeId")
        event.getJsonArray("Clean").map { it as String }.filterNot { hasReconnected(it, deadNodeId) }.forEach { clientId ->
            subscriptionManager.disconnectClient(clientId)
            inFlightMessages.remove(clientId)
            clientStatus.remove(clientId)
        }
        event.getJsonArray("Persistent").map { it as String }.filterNot { hasReconnected(it, deadNodeId) }.forEach { clientId ->
            clientStatus[clientId] = ClientStatus.PAUSED
        }
    }

    private fun hasReconnected(clientId: String, deadNodeId: String): Boolean {
        val nodeId = clientNodeMapping.get(clientId)
        return nodeId != null && nodeId != deadNodeId
    }

    /**
     * Open while retained messages are delivered after a SUBSCRIBE (the subscription is already
     * active, #232). Live messages delivered to the client meanwhile record their topic, and a
     * retained message for such a topic is skipped: it would be a duplicate or an older value than
     * the live one. A live copy of a message the lookup already delivered is skipped as well.
     */
    private class RetainedDeliveryWindow {
        // Topic filter and subscribe time (epoch millis) of each open window of the client
        val filters = ArrayList<Pair<String, Long>>()
        val liveTopics = HashSet<String>()
        val retainedUuids = HashSet<String>()
    }
    private val retainedDeliveryWindows = ConcurrentHashMap<String, RetainedDeliveryWindow>()

    private fun openRetainedDeliveryWindow(clientId: String, topicFilter: String): Pair<RetainedDeliveryWindow, Pair<String, Long>> {
        val entry = Pair(topicFilter, System.currentTimeMillis())
        val window = retainedDeliveryWindows.compute(clientId) { _, w ->
            (w ?: RetainedDeliveryWindow()).also { synchronized(it) { it.filters.add(entry) } }
        }!!
        return Pair(window, entry)
    }

    private fun closeRetainedDeliveryWindow(clientId: String, entry: Pair<String, Long>) {
        retainedDeliveryWindows.computeIfPresent(clientId) { _, w ->
            synchronized(w) {
                w.filters.remove(entry)
                if (w.filters.isEmpty()) null else w
            }
        }
    }

    /**
     * A retained message the broker accepted before the client subscribed, but routed after the
     * subscription became active (e.g. publish bulk processing), is the retained state at subscribe
     * time: its live copy keeps Retain = 1 ([MQTT-3.3.1-8], [MQTT-3.3.1-9]).
     */
    private fun acceptedBeforeSubscribe(clientId: String, msg: BrokerMessage): Boolean {
        val window = retainedDeliveryWindows[clientId] ?: return false
        val time = msg.time.toEpochMilli()
        return synchronized(window) {
            window.filters.any { (filter, start) -> time <= start && TopicTree.matches(filter, msg.topicName) }
        }
    }

    /** Record a live message for an open retained delivery window; [deliver] runs under its lock to keep the order. */
    private inline fun withLiveTopic(clientId: String, message: BrokerMessage, deliver: () -> Unit) {
        val window = retainedDeliveryWindows[clientId]
        if (window == null) {
            deliver()
        } else synchronized(window) {
            if (message.messageUuid in window.retainedUuids) {
                logger.finest { "Client [$clientId] Live message [${message.topicName}] skipped, already delivered as retained message" }
            } else {
                window.liveTopics.add(message.topicName)
                deliver()
            }
        }
    }

    /** Deliver a retained message unless a live message for its topic was already delivered. */
    private fun sendRetainedMessageToClient(clientId: String, window: RetainedDeliveryWindow, message: BrokerMessage) {
        synchronized(window) {
            if (message.topicName in window.liveTopics) {
                logger.finest { "Client [$clientId] Retained message [${message.topicName}] skipped, live message already delivered" }
            } else {
                window.retainedUuids.add(message.messageUuid)
                deliverMessageToClient(clientId, message)
            }
        }
    }

    private fun sendMessageToClient(clientId: String, message: BrokerMessage) =
        withLiveTopic(clientId, message) { deliverMessageToClient(clientId, message) }

    private fun deliverMessageToClient(clientId: String, message: BrokerMessage) {
        // All clients (internal and external) use eventBus with optional bulk messaging
        logger.finest { "Sending message to client '$clientId' on topic '${message.topicName}'" }
        if (!bulkMessagingEnabled) {
            // Fire-and-forget for all QoS levels: the client tracks QoS 1/2 delivery itself, and a
            // request() would schedule a reply timeout timer for every message
            vertx.eventBus().send(MqttClient.getMessagesAddress(clientId), message)
        } else {
            // Bulk messaging: buffer the message
            val buffer = clientBulkBuffer.getOrPut(clientId) {
                BulkMessageBuffer(ArrayBlockingQueue(bulkMessagingBulkSize * 2))
            }

            try {
                // ArrayBlockingQueue.add() is thread-safe, no lock needed
                buffer.messages.add(message)
                bulkMessagingClientsAdded.incrementAndGet()

                // Only lock when checking if we need to flush (to protect lastFlushTime and prevent double-flush)
                if (buffer.messages.size >= bulkMessagingBulkSize) {
                    buffer.lock.lock()
                    try {
                        // Double-check after acquiring lock
                        if (buffer.messages.size >= bulkMessagingBulkSize) {
                            val drained = ArrayList<BrokerMessage>()
                            buffer.messages.drainTo(drained)
                            if (drained.isNotEmpty()) {
                                val bulkMessage = BulkClientMessage(drained)
                                buffer.lastFlushTime = System.currentTimeMillis()
                                vertx.eventBus().send(MqttClient.getMessagesAddress(clientId), bulkMessage)
                                bulkMessagingClientsFlushed.addAndGet(bulkMessage.messages.size.toLong())
                                logger.finest { "Flushed bulk to client [$clientId]: ${bulkMessage.messages.size} messages (size threshold)" }
                            }
                        }
                    } finally {
                        buffer.lock.unlock()
                    }
                }
            } catch (e: IllegalStateException) {
                logger.warning("Bulk buffer overflow for client [$clientId], sending immediately: ${e.message}")
                vertx.eventBus().send(MqttClient.getMessagesAddress(clientId), message)
            }
        }
    }

    /**
     * Flush bulk message buffers for both local clients and remote nodes.
     * Called periodically by the bulk flusher timer or when buffers reach the bulk size limit.
     */
    private fun flushBulkBuffers() {
        val currentTime = System.currentTimeMillis()

        // Flush local client buffers
        val clientsToRemove = mutableListOf<String>()
        clientBulkBuffer.forEach { (clientId, buffer) ->
            buffer.lock.lock()
            try {
                val timeSinceFlush = currentTime - buffer.lastFlushTime
                val shouldFlush = buffer.messages.size > 0 &&
                                timeSinceFlush >= bulkMessagingTimeoutMs

                if (shouldFlush) {
                    val drained = ArrayList<BrokerMessage>()
                    buffer.messages.drainTo(drained)
                    if (drained.isNotEmpty()) {
                        val bulkMessage = BulkClientMessage(drained)
                        buffer.lastFlushTime = currentTime

                        vertx.eventBus().send(MqttClient.getMessagesAddress(clientId), bulkMessage)
                        bulkMessagingClientsFlushed.addAndGet(bulkMessage.messages.size.toLong())
                        logger.finest { "Flushed bulk to client [$clientId]: ${bulkMessage.messages.size} messages (timeout)" }
                    }
                }

                // Mark for removal if empty and stale
                if (buffer.messages.isEmpty() && (currentTime - buffer.lastFlushTime > 5000)) {
                    clientsToRemove.add(clientId)
                }
            } finally {
                buffer.lock.unlock()
            }
        }
        clientsToRemove.forEach { clientBulkBuffer.remove(it) }

        // Flush remote node buffers
        val nodesToRemove = mutableListOf<String>()
        nodeBulkBuffer.forEach { (nodeId, buffer) ->
            buffer.lock.lock()
            try {
                val timeSinceFlush = currentTime - buffer.lastFlushTime
                val shouldFlush = buffer.messages.size > 0 &&
                                timeSinceFlush >= bulkMessagingTimeoutMs

                if (shouldFlush) {
                    val drained = ArrayList<BrokerMessage>()
                    buffer.messages.drainTo(drained)
                    if (drained.isNotEmpty()) {
                        val bulkMessage = BulkNodeMessage(drained)
                        buffer.lastFlushTime = currentTime

                        sendToNode(nodeId, bulkMessage)
                        messageBusOut.addAndGet(bulkMessage.messages.size.toLong())
                        bulkMessagingNodesFlushed.addAndGet(bulkMessage.messages.size.toLong())
                        logger.finest { "Flushed bulk to node [$nodeId]: ${bulkMessage.messages.size} messages (timeout)" }
                    }
                }

                // Mark for removal if empty and stale
                if (buffer.messages.isEmpty() && (currentTime - buffer.lastFlushTime > 5000)) {
                    nodesToRemove.add(nodeId)
                }
            } finally {
                buffer.lock.unlock()
            }
        }
        nodesToRemove.forEach { nodeBulkBuffer.remove(it) }
    }

    private fun addInFlightMessage(clientId: String, message: BrokerMessage) {
        logger.fine { "Adding in-flight message to queue [${message.topicName}] [${message.getPayloadAsJson()}]}" }
        inFlightMessages[clientId]?.let { queue ->
            if (queue.remainingCapacity() == 0) {
                logger.warning("In-flight messages queue full [${Utils.getCurrentFunctionName()}]")
            } else {
                queue.put(message)
            }
        } ?: run {
            ArrayBlockingQueue<BrokerMessage>(10_000).let { // TODO: configurable
                inFlightMessages[clientId] = it
                it.put(message)
            }
        }
    }

    private fun flushInFlightToQueue(clientId: String) {
        inFlightMessages[clientId]?.let { queue ->
            // Only queue messages for clients with persistent sessions
            if (shouldPersistMessagesForClient(clientId)) {
                queue.forEach { enqueueMessage(it, listOf(clientId)) }
            }
            queue.clear()
        }
    }

    //----------------------------------------------------------------------------------------------------

    fun subscribeRequest(client: MqttClient, topicName: String, qos: MqttQoS, noLocal: Boolean = false, retainHandling: Int = 0, retainAsPublished: Boolean = false, subscriptionId: Int = 0): Future<Boolean> {
        val request = JsonObject()
            .put(Const.COMMAND_KEY, COMMAND_SUBSCRIBE)
            .put(Const.TOPIC_KEY, topicName)
            .put(Const.CLIENT_KEY, client.clientId)
            .put(Const.QOS_KEY, qos.value())
            .put("noLocal", noLocal)  // MQTT v5 No Local option
            .put("retainHandling", retainHandling)  // MQTT v5 Retain Handling option
            .put("retainAsPublished", retainAsPublished)  // MQTT v5 Retain As Published option
            .put("subscriptionId", subscriptionId)  // MQTT v5 Subscription Identifier (0 = none)
        val result = Promise.promise<Boolean>()

        vertx.eventBus().request<Boolean>(commandAddress(), request, LOCAL_ONLY).onComplete { ar ->
            if (ar.succeeded()) {
                result.complete(ar.result().body())
            } else {
                val error = ar.cause()
                logger.severe("Subscribe request failed [${error}] [${Utils.getCurrentFunctionName()}]")
                result.fail(error)
            }
        }

        // Check for OA subscription (!OA/<namespace>/<operation>/<name>)
        val oaParsed = Oa4jBridge.parseOaTopic(topicName)
        if (oaParsed != null) {
            val (namespace, operation, name) = oaParsed
            when (operation) {
                Oa4jBridge.OP_DPS -> {
                    logger.fine { "OA dps subscription detected for client [${client.clientId}]: namespace='$namespace', dp='$name'" }
                    val oaRequest = JsonObject()
                        .put("clientId", client.clientId)
                        .put("namespace", namespace)
                        .put("datapointName", name)
                        .put("mqttTopic", topicName)
                    vertx.eventBus().publish(EventBusAddresses.Oa4jBridge.SUBSCRIPTION_ADD, oaRequest)
                }
                // Future: Oa4jBridge.OP_DPT, Oa4jBridge.OP_SQL handlers
            }
        }

        return result.future()
    }

    private fun subscribeCommand(command: Message<JsonObject>) {
        val clientId = command.body().getString(Const.CLIENT_KEY)
        val topicName = command.body().getString(Const.TOPIC_KEY)
        val qos = MqttQoS.valueOf(command.body().getInteger(Const.QOS_KEY))
        val noLocal = command.body().getBoolean("noLocal", false)  // MQTT v5 No Local flag
        val retainHandling = command.body().getInteger("retainHandling", 0)  // MQTT v5 Retain Handling
        val retainAsPublished = command.body().getBoolean("retainAsPublished", false)  // MQTT v5 Retain As Published
        val subscriptionId = command.body().getInteger("subscriptionId", 0)  // MQTT v5 Subscription Identifier

        // Defensive guard: prevent adding root wildcard subscription when disabled
        if (topicName == "#" && !Monster.allowRootWildcardSubscription()) {
            logger.warning("Client [$clientId] attempted to add root wildcard subscription '#' which is disabled by configuration. Rejecting.")
            command.reply(false)
            return
        }

        // MQTT v5 Retain Handling:
        // 0 = Send retained messages
        // 1 = Send retained messages only if new subscription (not checking for now)
        // 2 = Never send retained messages
        val shouldSendRetained = when (retainHandling) {
            2 -> false  // Never send retained
            1 -> !subscriptionManager.hasSubscription(clientId, topicName)  // Send only if new subscription
            else -> true  // Always send retained (default)
        }

        if (shouldSendRetained) {
            // The subscription is active (and SUBACK sent) before the retained lookup, which can take
            // a while on a database store, so no live message published meanwhile is lost (#232).
            // Retained messages may follow the SUBACK (MQTT 3.1.1 §3.8.4, 5.0 §3.8.4).
            val (window, windowEntry) = openRetainedDeliveryWindow(clientId, topicName)
            addSubscription(MqttSubscription(clientId, topicName, qos, noLocal, retainHandling, retainAsPublished, subscriptionId))
            command.reply(true)
            messageHandler.findRetainedMessages(topicName, 0) { message -> // TODO: max must be configurable
                logger.finest { "Publish retained message [${message.topicName}] [${Utils.getCurrentFunctionName()}]" }
                val effectiveMessage = if (qos.value() < message.qosLevel) message.cloneWithNewQoS(qos.value()) else message
                
                // MQTT 3.1.1 §3.3.1.3 / MQTT 5.0 §3.3.1.3: retain flag MUST be 1 on retained messages
                // delivered at subscription time. The stored message already has isRetain=true, so no
                // adjustment is needed here. RAP only affects the live-message forwarding path.
                
                sendRetainedMessageToClient(clientId, window, effectiveMessage)
            }.onComplete {
                closeRetainedDeliveryWindow(clientId, windowEntry)
                logger.finest { "Retained messages published [${it.result()}] [${Utils.getCurrentFunctionName()}]" }
            }
        } else {
            // Skip retained messages, just add subscription
            addSubscription(MqttSubscription(clientId, topicName, qos, noLocal, retainHandling, retainAsPublished, subscriptionId))
            command.reply(true)
        }
    }

    //----------------------------------------------------------------------------------------------------

    fun unsubscribeRequest(client: MqttClient, topicName: String) {
        val request = JsonObject()
            .put(Const.COMMAND_KEY, COMMAND_UNSUBSCRIBE)
            .put(Const.TOPIC_KEY, topicName)
            .put(Const.CLIENT_KEY, client.clientId)
        vertx.eventBus().request<Boolean>(commandAddress(), request, LOCAL_ONLY)
            .onFailure { error ->
                logger.severe("Unsubscribe request failed [${error}] [${Utils.getCurrentFunctionName()}]")
            }
    }

    private fun unsubscribeCommand(command: Message<JsonObject>) {
        val clientId = command.body().getString(Const.CLIENT_KEY)
        val topicName = command.body().getString(Const.TOPIC_KEY)
        delSubscription(MqttSubscription(clientId, topicName, MqttQoS.FAILURE /* not needed */))
        command.reply(true)
    }

    //----------------------------------------------------------------------------------------------------

    /** Publishes a new message on this broker and on the links to other brokers, or only on this broker if it comes from PeerLink. */
    fun publishMessage(original: BrokerMessage) = publishMessage(original, null)

    /**
     * As [publishMessage], for a publisher that waits for the result and stops while [isMessageQueueFull].
     *
     * @return completes when the message is in the queue store for all persistent sessions that need it. If the
     *   store is not shared by the cluster, these are only the sessions of this node. Fails if the message does not
     *   get into all queues. It can complete on any thread.
     */
    fun publishAndStore(original: BrokerMessage): Future<Void> {
        val receipt = if (acknowledgeAfterWrite && original.qosLevel > 0) WriteReceipt() else null
        publishMessage(original, receipt)
        return receipt?.future ?: WRITTEN
    }

    private fun publishMessage(original: BrokerMessage, receipt: WriteReceipt?) {
        var resolved = VirtualTopicTreeManager.canonical(original) ?: return receipt?.done() ?: Unit
        if (receipt != null) {
            // A message object can be published several times
            if (resolved.receipt == null) resolved.receipt = receipt else resolved = resolved.copy(receipt = receipt)
        }
        if (isFromPeerLink(resolved)) {
            messageBusIn.incrementAndGet()
            applyMessage(resolved)
        } else if (messageBus.copies == null) {
            peerLinkManager?.capture(resolved)
            applyMessage(resolved)
            publishToExternalBus(resolved)
        } else {
            applyMessage(publishToLinks(resolved))
        }
    }

    /** All writes for the messages are added to their receipts within [action]. */
    private inline fun route(messages: List<BrokerMessage>, action: () -> Unit) {
        try {
            action()
        } catch (e: Exception) {
            messages.forEach { it.receipt?.fail(e) }
            throw e
        } finally {
            messages.forEach { message ->
                message.receipt?.done()
                message.receipt = null
            }
        }
    }

    /** Both links need the messages of a topic in the order of their numbers, so only one message at a time gets one. */
    private fun publishToLinks(original: BrokerMessage): BrokerMessage =
        publishLocks[Math.floorMod(original.topicName.hashCode(), publishLocks.size)].withLock {
            withOrigin(original).also { message ->
                peerLinkManager?.capture(message)
                publishToExternalBus(message)
            }
        }

    /**
     * Publishes the retained message of a topic again. The other brokers have replaced it with the last will of a client
     * that is connected to this broker now. Returns false if there is none.
     */
    fun resendRetained(topicName: String): Boolean {
        val retained = messageHandler.getRetainedStore()[topicName]?.takeIf { it.payload.isNotEmpty() } ?: return false
        // As a new message of this broker, because the others know this one already and would skip it
        publishToLinks(retained.copy(
            messageUuid = Utils.getUuid(), isRetain = true, isDup = false, isWill = false, peer = null, peerSource = null, origin = null
        ))
        return true
    }

    fun applyRetainedOnly(message: BrokerMessage): Future<Void> {
        return messageHandler.saveMessage(message)
    }

    /** Sends a message to the external bus, if there is one. Messages of PeerLink do not get there on their own. */
    fun publishToExternalBus(message: BrokerMessage) {
        if (messageBus.isExternalTransport) messageBus.publishMessageToBus(message, countBusOut)
    }

    internal fun receiveFromExternalBus(original: BrokerMessage) {
        val message = VirtualTopicTreeManager.canonical(original) ?: return
        // As for clients, the real topic behind a virtual one has to be allowed too
        if (message !== original && !messageBus.isFederated(message.topicName)) return
        // As PeerLink does it, and only for its sources: otherwise the client here can be another one with the same id
        if (message.isWill && isConnected(message.clientId) &&
            message.origin?.let { peerLinkManager?.isReplica(message.topicName, it) } == true) {
            // For every copy, because a broker behind Zenoh can have got the will later than this one through PeerLink
            if (message.isRetain) resendRetained(message.topicName)
            return
        }
        if (isFromPeerLink(message)) {
            // A message of this broker that another one got through PeerLink and forwarded
            if (message.peerSource != null && message.peerSource == peerLinkManager?.nodeId) return
            if (message.origin != null && message.origin?.source == ownSource) return
        } else {
            // Every copy goes on, not only the first one, because the PeerLink consumers of this broker may get no other
            peerLinkManager?.capture(message)
        }
        fun apply(message: BrokerMessage) {
            messageBusIn.incrementAndGet()
            applyMessage(peerLinkManager?.asReplica(message) ?: message)
        }
        val copies = messageBus.copies
        if (copies == null) apply(message) else copies.applyOnce(message, ::apply)
    }

    private fun isFromPeerLink(message: BrokerMessage) = message.peer != null || message.peerSource != null

    /** The name of this broker in the origin of its messages, or null if they need none. */
    private val ownSource: String?
        get() = messageBus.copies?.let { peerLinkManager?.nodeId ?: it.source }

    private val publishLocks = Array(256) { ReentrantLock() }

    private fun withOrigin(message: BrokerMessage): BrokerMessage {
        val origin = MessageCopies.newOrigin(ownSource ?: return message)
        // A message object can be published several times, and the links may still use it
        return if (message.origin == null) message.also { it.origin = origin } else message.copy(origin = origin)
    }

    private fun applyMessage(message: BrokerMessage) {
        // NEW: If publish bulk processing is enabled, buffer the message instead of processing immediately
        if (publishBulkProcessingEnabled) {
            try {
                // ArrayBlockingQueue.add() is thread-safe, no lock needed
                publishBulkBuffer.messages.add(message)

                // Only lock when checking if we need to flush (to protect lastFlushTime and prevent double-flush)
                if (publishBulkBuffer.messages.size >= publishBulkSize) {
                    publishBulkBuffer.lock.lock()
                    try {
                        // Double-check after acquiring lock (prevent concurrent flushes)
                        if (publishBulkBuffer.messages.size >= publishBulkSize) {
                            flushPublishBatch()
                        }
                    } finally {
                        publishBulkBuffer.lock.unlock()
                    }
                } else if (message.receipt != null) {
                    isPublisherWaiting = true
                    flushForWaitingPublisher()
                }
            } catch (e: IllegalStateException) {
                logger.warning("Publish bulk buffer overflow, processing message immediately")
                processMessageImmediately(message)
            }
        } else {
            // Original single-message processing path
            processMessageImmediately(message)
        }

        // Still save to archive (happens for both paths)
        messageHandler.saveMessage(message)
    }

    /**
     * Process a single message immediately (original publishMessage logic).
     * Used when bulk processing is disabled or as fallback.
     */
    private fun processMessageImmediately(message: BrokerMessage) = route(listOf(message)) {
        // Single node: every subscription is local, skip the scan over all topic filters
        if (!Monster.isClustered()) {
            processMessageForLocalClients(message)
            return@route
        }

        // Determine which nodes need this message based on topic subscriptions
        val targetNodes = getTargetNodesForTopic(message.topicName)
        val localNodeId = Monster.getClusterNodeId(vertx)

        val remoteNodes = targetNodes.filter { it != localNodeId }

        logger.finest { "Publishing message [${message.topicName}] to nodes [${targetNodes.joinToString(",")}]" }

        // Send to local clients if this node has subscriptions, and queue for the sessions on all nodes
        val queueForAll = isQueueShared && message.qosLevel > 0
        if (queueForAll || targetNodes.contains(localNodeId)) {
            processMessageForLocalClients(message, if (queueForAll) QueueScope.ALL_SESSIONS else QueueScope.LOCAL_CLIENTS)
        }

        // Send to remote nodes that have subscriptions (excluding local node)
        // Use publish() instead of send() for fire-and-forget delivery (non-blocking)
        // This prevents backpressure on the publisher when EventBus queues build up
        if (!bulkMessagingEnabled) {
            remoteNodes.forEach { nodeId ->
                sendToNode(nodeId, message)
                messageBusOut.incrementAndGet()
            }
        } else {
            // Bulk messaging: buffer messages for remote nodes
            remoteNodes.forEach { nodeId ->
                val buffer = nodeBulkBuffer.getOrPut(nodeId) {
                    BulkMessageBuffer(ArrayBlockingQueue(bulkMessagingBulkSize * 2))
                }

                try {
                    // ArrayBlockingQueue.add() is thread-safe, no lock needed
                    buffer.messages.add(message)

                    // Only lock when checking if we need to flush
                    if (buffer.messages.size >= bulkMessagingBulkSize) {
                        buffer.lock.lock()
                        try {
                            // Double-check after acquiring lock
                            if (buffer.messages.size >= bulkMessagingBulkSize) {
                                val drained = ArrayList<BrokerMessage>()
                                buffer.messages.drainTo(drained)
                                if (drained.isNotEmpty()) {
                                    val bulkMessage = BulkNodeMessage(drained)
                                    buffer.lastFlushTime = System.currentTimeMillis()
                                    sendToNode(nodeId, bulkMessage)
                                    messageBusOut.addAndGet(bulkMessage.messages.size.toLong())
                                    logger.finest { "Flushed bulk to node [$nodeId]: ${bulkMessage.messages.size} messages (size threshold)" }
                                }
                            }
                        } finally {
                            buffer.lock.unlock()
                        }
                    }
                } catch (e: IllegalStateException) {
                    logger.warning("Bulk buffer overflow for node [$nodeId], sending immediately")
                    sendToNode(nodeId, message)
                    messageBusOut.incrementAndGet()
                }
            }
        }
    }

    /**
     * A publisher that waits for the acknowledgement must not wait for the timer too. Messages that arrive while
     * the workers are busy are the next batch, the workers call this when they have finished.
     */
    internal fun flushForWaitingPublisher() {
        if (isPublisherWaiting && publishWorkerPool?.isIdle == true) flushPublishBatch()
    }

    /**
     * Flush the publish bulk batch to worker processing.
     * Sends batch to worker pool for parallel processing.
     *
     * NOTE: Locking is only used to protect the lastFlushTime field and prevent
     * concurrent flushes. The ArrayBlockingQueue itself is thread-safe.
     */
    private fun flushPublishBatch() {
        // Quick check without lock (acceptable if we miss a flush, timer will catch it)
        if (publishBulkBuffer.messages.isEmpty()) return

        publishBulkBuffer.lock.lock()
        try {
            // Re-check after acquiring lock to ensure we still have messages
            if (publishBulkBuffer.messages.isEmpty()) return

            isPublisherWaiting = false
            val drained = ArrayList<BrokerMessage>()
            publishBulkBuffer.messages.drainTo(drained)
            if (drained.isNotEmpty()) {
                val batch = PublishBatch(drained)
                publishBulkBuffer.lastFlushTime = System.currentTimeMillis()

                logger.finest { "Flushed publish batch: ${batch.messages.size} messages" }

                // Send to worker pool for parallel processing (outside lock to avoid contention)
                if (publishWorkerPool != null) {
                    publishWorkerPool!!.sendBatch(batch)
                } else {
                    // Fallback: process directly if pool not initialized
                    logger.warning("Worker pool not initialized, processing batch directly")
                    processBatchDirectly(batch)
                }
            }
        } finally {
            publishBulkBuffer.lock.unlock()
        }
    }

    /**
     * Process a batch of messages directly (for Phase 1).
     * Phase 2 will move this logic to worker threads.
     * This function groups messages by topic to minimize subscription lookups.
     */
    private fun processBatchDirectly(batch: PublishBatch) {
        val startTime = System.currentTimeMillis()

        // Step 1: Group messages by topic
        val messagesByTopic = batch.messages.groupBy { it.topicName }
        logger.finest { "Processing batch: ${batch.messages.size} messages, ${messagesByTopic.size} unique topics" }

        // Step 2: For each topic, process all messages together
        messagesByTopic.forEach { (topicName, messages) ->
            processTopic(topicName, messages)
        }

        val duration = System.currentTimeMillis() - startTime
        logger.finest { "Batch processed in ${duration}ms (${batch.messages.size} messages)" }
    }

    /**
     * Process all messages for a single topic.
     * Performs subscription lookup once per topic instead of per message.
     * Made internal so PublishWorker can call it.
     */
    internal fun processTopic(topicName: String, messages: List<BrokerMessage>) = route(messages) {
        val resolver = VirtualTopicTreeManager.resolver()
        if (resolver.isEmpty) {
            processTopicLocal(topicName, messages)
        } else {
            resolver.presentations(topicName).forEach { topic ->
                processTopicLocal(topic, if (topic == topicName) messages else messages.map { VtResolver.virtualCopy(it, topic) })
            }
        }

        // Handle remote nodes (they project the canonical message themselves)
        if (Monster.isClustered()) {
            val localNodeId = Monster.getClusterNodeId(vertx)
            val targetNodes = getTargetNodesForTopic(topicName)
            val remoteNodes = targetNodes.filter { it != localNodeId }

            remoteNodes.forEach { nodeId ->
                forwardToRemoteNode(messages, nodeId)
            }
        }
    }

    private fun processTopicLocal(topicName: String, messages: List<BrokerMessage>) {
        notifyMessageListeners(topicName, messages)

        // Group messages by sender for noLocal filtering
        val localNodeId = Monster.getClusterNodeId(vertx)
        messages.groupBy { it.senderId }.forEach { (senderId, msgsFromSender) ->
            // Single subscription lookup with noLocal filtering
            val allSubscribers = findClientsFiltered(topicName, senderId)

            if (allSubscribers.isEmpty()) {
                return@forEach
            }

            // Group by QoS and process all subscribers
            msgsFromSender.groupBy { it.qosLevel }.forEach { (msgQos, msgsWithQos) ->
                // In cluster mode, only process clients on this node and queue for persistent sessions.
                // Other remote clients will be handled when the message is forwarded to their node
                // via forwardToRemoteNode() below.
                val subscribers = if (Monster.isClustered()) {
                    val (sessions, others) = allSubscribers.partition { (clientId, subscriptionQos) ->
                        queuedByPublisher(clientId, minOf(subscriptionQos, msgQos))
                    }
                    queueForSessions(msgsWithQos, sessions)
                    others.filter { (clientId, _) ->
                        val clientNodeId = clientNodeMapping.get(clientId)
                        clientNodeId == null || clientNodeId == localNodeId
                    }
                } else {
                    allSubscribers
                }

                if (subscribers.isEmpty()) {
                    return@forEach
                }

                // Treat clients as online if they're either explicitly ONLINE or not in clientStatus (internal clients)
                val (onlineClients, otherClients) = subscribers.partition { (clientId, _) ->
                    clientStatus[clientId] == ClientStatus.ONLINE || clientStatus[clientId] == null
                }

                // Send to online clients (includes internal clients not in clientStatus)
                forwardBulkToOnlineClients(msgsWithQos, onlineClients, msgQos)

                // Handle created and offline clients
                handleCreatedAndOfflineClients(msgsWithQos, otherClients, msgQos)
            }
        }
    }

    /**
     * Forward bulk of messages to online clients using existing bulk messaging system.
     * Uses queue-first for QoS 1+ messages to persistent session clients.
     *
     * IMPORTANT: The qos parameter is the message's QoS, not the effective QoS.
     * Effective QoS = min(subscriptionQoS, messageQoS) and must be calculated per client.
     * 
     * RAP (Retain As Published): Controls whether retain flag is preserved or cleared.
     * - RAP=true: Preserve original message's retain flag
     * - RAP=false (default): Clear retain flag (set to false)
     */
    /**
     * Retain flag for live delivery (MQTT 3.1.1/5 §3.3.1.3): cleared unless the subscription has
     * Retain As Published set. Only looked up when the message actually carries the retain flag.
     */
    private fun effectiveRetain(clientId: String, msg: BrokerMessage): Boolean {
        if (!msg.isRetain) return false
        if (retainedDeliveryWindows.isNotEmpty() && acceptedBeforeSubscribe(clientId, msg)) return true
        return try {
            subscriptionManager.getRetainAsPublished(clientId, msg.topicName)
        } catch (e: Exception) {
            logger.warning("Error getting RAP for client $clientId: ${e.message}")
            false
        }
    }

    private fun forwardBulkToOnlineClients(
        messages: List<BrokerMessage>,
        clients: List<Pair<String, Int>>,
        qos: Int
    ) {
        // Separate persistent and clean session clients for queue-first logic
        val (persistentClients, cleanClients) = clients.partition { (clientId, _) ->
            shouldPersistMessagesForClient(clientId)
        }

        // For persistent session clients: queue-first ONLY if effective QoS > 0
        // Effective QoS = min(subscriptionQoS, messageQoS)
        // Triggers are sent after DB write completes (see msgAddQueue)
        if (persistentClients.isNotEmpty()) {
            // Group persistent clients by their subscription QoS to determine effective QoS
            persistentClients.forEach { (clientId, subscriptionQos) ->
                messages.forEach { msg ->
                    try {
                        val effectiveQos = if (subscriptionQos < msg.qosLevel) subscriptionQos else msg.qosLevel
                        val messageForClient = msg.cloneForSubscriber(effectiveQos, effectiveRetain(clientId, msg))
                        if (effectiveQos > 0) {
                            // Queue-first for QoS 1+
                            enqueueMessage(messageForClient, listOf(clientId))
                        } else {
                            // QoS 0: send directly
                            sendMessageToClient(clientId, messageForClient)
                        }
                    } catch (e: Exception) {
                        logger.warning("Error forwarding message to persistent client $clientId: ${e.message}")
                        msg.receipt?.fail(e)
                    }
                }
            }
        }

        // For clean session clients: always send directly (no persistence needed)
        cleanClients.forEach { (clientId, subscriptionQos) ->
            messages.forEach { msg ->
                try {
                    val effectiveQos = if (subscriptionQos < msg.qosLevel) subscriptionQos else msg.qosLevel
                    sendMessageToClient(clientId, msg.cloneForSubscriber(effectiveQos, effectiveRetain(clientId, msg)))
                } catch (e: Exception) {
                    logger.severe("Error forwarding message to clean session client $clientId: ${e.message}")
                    e.printStackTrace()
                }
            }
        }
    }

    /**
     * Handle messages for created and offline clients.
     *
     * IMPORTANT: The qos parameter is the message's QoS, not the effective QoS.
     * Effective QoS = min(subscriptionQoS, messageQoS) and must be calculated per client.
     * Only queue messages if effective QoS > 0.
     */
    private fun handleCreatedAndOfflineClients(
        messages: List<BrokerMessage>,
        clients: List<Pair<String, Int>>,
        qos: Int
    ) {
        val eligibleMessages = if (peerLinkReceiveQueue) messages else messages.filter { it.peer == null }
        if (eligibleMessages.isEmpty()) return

        val (createdClients, offlineClients) = clients.partition { (clientId, _) -> isBufferedWhileConnecting(clientId) }

        // Created clients: queue in-flight (only if effective QoS > 0)
        createdClients.forEach { (clientId, subscriptionQos) ->
            eligibleMessages.forEach { msg ->
                val effectiveQos = if (subscriptionQos < msg.qosLevel) subscriptionQos else msg.qosLevel
                if (effectiveQos > 0) {
                    val messageToQueue = if (effectiveQos < msg.qosLevel) {
                        msg.cloneWithNewQoS(effectiveQos)
                    } else {
                        msg
                    }
                    addInFlightMessage(clientId, messageToQueue)
                }
                // QoS 0 messages for created clients are simply dropped (fire-and-forget)
            }
        }

        // Offline persistent clients: queue for later delivery (only if effective QoS > 0)
        if (offlineClients.isNotEmpty()) {
            val persistentClients = offlineClients.filter { (clientId, _) ->
                shouldPersistMessagesForClient(clientId)
            }
            persistentClients.forEach { (clientId, subscriptionQos) ->
                eligibleMessages.forEach { msg ->
                    val effectiveQos = if (subscriptionQos < msg.qosLevel) subscriptionQos else msg.qosLevel
                    if (effectiveQos > 0) {
                        val messageToQueue = if (effectiveQos < msg.qosLevel) {
                            msg.cloneWithNewQoS(effectiveQos)
                        } else {
                            msg
                        }
                        enqueueMessage(messageToQueue, listOf(clientId))
                    }
                    // QoS 0 messages for offline clients are simply dropped (fire-and-forget)
                }
            }
        }
    }

    private fun sendToNode(nodeId: String, message: Any) {
        val options = DeliveryOptions()
        // Without this, e.g. from a node with an older version, the other node queues for its clients
        if (isQueueShared) options.addHeader(SESSIONS_QUEUED_HEADER, "true")
        vertx.eventBus().publish(nodeMessageAddress(nodeId), message, options)
    }

    /**
     * Forward messages to remote node.
     */
    private fun forwardToRemoteNode(messages: List<BrokerMessage>, nodeId: String) {
        if (!bulkMessagingEnabled) {
            messages.forEach { msg ->
                sendToNode(nodeId, msg)
                messageBusOut.incrementAndGet()
            }
        } else {
            // Use bulk messaging for remote nodes
            // Get or create buffer once, then add all messages
            val buffer = nodeBulkBuffer.getOrPut(nodeId) {
                BulkMessageBuffer(ArrayBlockingQueue(bulkMessagingBulkSize * 2))
            }

            try {
                // Add all messages to buffer (ArrayBlockingQueue.add() is thread-safe)
                messages.forEach { msg ->
                    buffer.messages.add(msg)
                    bulkMessagingNodesAdded.incrementAndGet()
                }

                // Only lock when checking if we need to flush
                if (buffer.messages.size >= bulkMessagingBulkSize) {
                    buffer.lock.lock()
                    try {
                        // Double-check after acquiring lock
                        if (buffer.messages.size >= bulkMessagingBulkSize) {
                            val drained = ArrayList<BrokerMessage>()
                            buffer.messages.drainTo(drained)
                            if (drained.isNotEmpty()) {
                                val bulkMessage = BulkNodeMessage(drained)
                                buffer.lastFlushTime = System.currentTimeMillis()
                                sendToNode(nodeId, bulkMessage)
                                messageBusOut.addAndGet(bulkMessage.messages.size.toLong())
                                bulkMessagingNodesFlushed.addAndGet(bulkMessage.messages.size.toLong())
                                logger.finest { "Flushed bulk to node [$nodeId]: ${bulkMessage.messages.size} messages" }
                            }
                        }
                    } finally {
                        buffer.lock.unlock()
                    }
                }
            } catch (e: IllegalStateException) {
                logger.warning("Bulk buffer overflow for node [$nodeId], sending messages individually")
                messages.forEach { msg ->
                    sendToNode(nodeId, msg)
                    messageBusOut.incrementAndGet()
                }
            }
        }
    }

    /**
     * Publish a message internally (for OPC UA Server writes back to MQTT)
     * @param clientId Internal client identifier (for sender tracking)
     * @param message The MQTT message to publish
     */
    fun publishInternal(clientId: String, message: BrokerMessage) {
        logger.finest("Internal publish: Client '$clientId' publishing to '${message.topicName}'")

        // Create message with sender identification for loop prevention
        val messageWithSender = BrokerMessage(
            messageUuid = message.messageUuid,
            messageId = message.messageId,
            topicName = message.topicName,
            payload = message.payload,
            qosLevel = message.qosLevel,
            isRetain = message.isRetain,
            isDup = message.isDup,
            isQueued = message.isQueued,
            clientId = clientId,
            time = message.time,
            senderId = clientId  // Mark sender for loop prevention
        )

        // Route through normal message handling
        publishMessage(messageWithSender)
    }

    private fun messageWithQos(message: BrokerMessage, qos: Int): BrokerMessage {
        return if (qos < message.qosLevel) {
            message.cloneWithNewQoS(qos)
        } else {
            message
        }
    }

    // REMOVED: consumeMessageFromBus - no longer needed
    // External messages from Kafka now go through publishMessage() for targeted distribution

    /**
     * Notify external message listeners (GraphQL subscriptions, I3X) for messages on a given topic.
     * Called from both the single-message and bulk-processing paths.
     */
    private fun notifyMessageListeners(topicName: String, messages: List<BrokerMessage>) {
        if (messageListeners.isEmpty()) return
        val eligible = if (peerLinkReceiveBus) messages else messages.filter { it.peer == null }
        if (eligible.isEmpty()) return
        messageListeners.values.forEach { (topicFilters, callback) ->
            if (topicFilters.any { filter -> matchesTopicFilter(topicName, filter) }) {
                eligible.forEach { message ->
                    try {
                        callback(message)
                    } catch (e: Exception) {
                        logger.warning("Error invoking message listener: ${e.message}")
                    }
                }
            }
        }
    }

    // Process messages for local clients only (used for both external and targeted internal messages).
    // Virtual topic trees: the canonical message is delivered once per presented topic name
    // (physical name and every virtual projection).
    private fun processMessageForLocalClients(message: BrokerMessage, scope: QueueScope = QueueScope.LOCAL_CLIENTS) {
        val resolver = VirtualTopicTreeManager.resolver()
        if (resolver.isEmpty) {
            processPresentationForLocalClients(message, scope)
            return
        }
        resolver.presentations(message.topicName).forEach { topic ->
            processPresentationForLocalClients(
                if (topic == message.topicName) message else VtResolver.virtualCopy(message, topic),
                scope
            )
        }
    }

    private fun processPresentationForLocalClients(message: BrokerMessage, scope: QueueScope) {
        val localNodeId = Monster.getClusterNodeId(vertx)

        notifyMessageListeners(message.topicName, listOf(message))

        // MQTT v5: Filter out senders with noLocal subscriptions
        val filteredClients = findClientsFiltered(message.topicName, message.senderId)
        filteredClients.groupBy { (clientId, subscriptionQos) ->
            if (subscriptionQos < message.qosLevel) subscriptionQos else message.qosLevel // Potentially downgrade QoS
        }.forEach { (qos, clients) ->
            val m = messageWithQos(message, qos) // Potentially downgrade QoS

            val (sessions, others) = if (scope == QueueScope.LOCAL_CLIENTS) Pair(emptyList(), clients)
                else clients.partition { (clientId, _) -> queuedByPublisher(clientId, qos) }
            if (scope == QueueScope.ALL_SESSIONS) {
                queueForSessions(listOf(m), sessions)
            } else if (retainedDeliveryWindows.isNotEmpty()) {
                // The queued copy is newer than a retained message still to be delivered
                sessions.forEach { (clientId, _) -> withLiveTopic(clientId, m) {} }
            }

            // Group clients by their node - only process clients on this node
            val localClients = others.filter { (clientId, _) ->
                val clientNodeId = clientNodeMapping.get(clientId)
                clientNodeId == null || clientNodeId == localNodeId // null means client not yet mapped or local
            }

            logger.finest { "Processing [${localClients.size}] local clients out of [${clients.size}] total clients [${Utils.getCurrentFunctionName()}]" }

            // Helper: apply RAP (Retain As Published) logic for live message forwarding.
            // MQTT 3.1.1 §3.3.1.3 / MQTT 5.0 §3.3.1.3: retain flag MUST be 0 for live delivery
            // unless the subscriber has RAP=true (MQTT 5.0 only).
            fun messageForClient(clientId: String, msg: BrokerMessage): BrokerMessage {
                if (!msg.isRetain) return msg
                if (retainedDeliveryWindows.isNotEmpty() && acceptedBeforeSubscribe(clientId, msg)) return msg
                val rap = try { subscriptionManager.getRetainAsPublished(clientId, msg.topicName) } catch (e: Exception) { false }
                return if (rap) msg else msg.cloneWithRetainFlag(false)
            }

            when (qos) {
                0 -> {
                    // QoS 0: Batch deliver with event loop yields to prevent blocking
                    processClientBatchAsync(localClients, m) { clientId, msg ->
                        sendMessageToClient(clientId, messageForClient(clientId, msg))
                    }
                }
                1, 2 -> {
                    // Treat internal clients (clientStatus == null) as online,
                    // same as processTopic/forwardBulkToOnlineClients does
                    val (online, others) = localClients.partition { (clientId, _) ->
                        clientStatus[clientId] == ClientStatus.ONLINE || clientStatus[clientId] == null
                    }
                    logger.finest { "Online [${online.size}] Other [${others.size}] [${Utils.getCurrentFunctionName()}]" }

                    // Separate online clients into persistent and clean session
                    val (persistentOnline, cleanOnline) = online.partition { (clientId, _) ->
                        shouldPersistMessagesForClient(clientId)
                    }

                    // Queue-first for persistent session online clients: queue first
                    // Triggers are sent after DB write completes (see msgAddQueue)
                    if (persistentOnline.isNotEmpty()) {
                        persistentOnline.forEach { (clientId, _) ->
                            enqueueMessage(messageForClient(clientId, m), listOf(clientId))
                        }
                        logger.finest { "Queue-first: enqueued message for ${persistentOnline.size} persistent online clients [${Utils.getCurrentFunctionName()}]" }
                    }

                    // Clean session online clients (and internal clients): send directly (no persistence needed)
                    processClientBatchAsync(cleanOnline, m) { clientId, msg ->
                        sendMessageToClient(clientId, messageForClient(clientId, msg))
                    }

                    if (others.isNotEmpty() && (m.peer == null || peerLinkReceiveQueue)) {
                        val (created, offline) = others.partition { (clientId, _) -> isBufferedWhileConnecting(clientId) }
                        logger.finest { "Created [${created.size}] Offline [${offline.size}] [${Utils.getCurrentFunctionName()}]" }
                        created.forEach { (clientId, _) ->
                            addInFlightMessage(clientId, messageForClient(clientId, m))
                        }
                        if (offline.isNotEmpty()) {
                            // Only queue messages for clients with persistent sessions
                            val persistentClients = offline.filter { (clientId, _) ->
                                shouldPersistMessagesForClient(clientId)
                            }
                            persistentClients.forEach { (clientId, _) ->
                                enqueueMessage(messageForClient(clientId, m), listOf(clientId))
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * Process client batch delivery asynchronously.
     * Batches clients into chunks and yields control to event loop between batches
     * to prevent blocking when delivering to many clients (1000+).
     *
     * @param clients List of (clientId, subscriptionQos) pairs
     * @param message The message to send
     * @param sendFn Function to send message to client: (clientId, message) -> Unit
     */
    private fun processClientBatchAsync(
        clients: List<Pair<String, Int>>,
        message: BrokerMessage,
        sendFn: (String, BrokerMessage) -> Unit
    ) {
        val BATCH_SIZE = 100  // Process 100 clients per event loop tick

        if (clients.size <= BATCH_SIZE) {
            // Small number of clients: process synchronously
            clients.forEach { (clientId, _) ->
                sendFn(clientId, message)
            }
            return
        }

        // Large number of clients: batch with event loop yields
        val batches = clients.chunked(BATCH_SIZE)
        var batchIndex = 0

        fun processBatch() {
            if (batchIndex >= batches.size) return

            val currentBatch = batches[batchIndex]
            currentBatch.forEach { (clientId, _) ->
                sendFn(clientId, message)
            }

            batchIndex++
            if (batchIndex < batches.size) {
                // Yield to event loop to allow other messages to be processed
                vertx.runOnContext { processBatch() }
            }
        }

        processBatch()
    }

    // Helper function to determine target nodes for a topic (including nodes subscribed to its virtual presentations)
    private fun getTargetNodesForTopic(topicName: String): Set<String> {
        val resolver = VirtualTopicTreeManager.resolver()
        if (resolver.isEmpty) return topicNodeMapping.findValuesMatchingTopic(topicName)
        val out = HashSet<String>()
        resolver.presentations(topicName).forEach { out.addAll(topicNodeMapping.findValuesMatchingTopic(it)) }
        return out
    }

    // Simple topic filter matching using unified matcher
    private fun matchesTopicFilter(topicName: String, topicFilter: String): Boolean =
        TopicTree.matches(topicFilter, topicName)

    // --------------------------------------------------------------------------------------------------------
    // Internal client subscription management
    // --------------------------------------------------------------------------------------------------------

    /**
     * Subscribe an internal client to an MQTT topic.
     * Internal clients are treated as regular MQTT subscribers in the subscription manager,
     * but messages are delivered via eventBus instead of persistent queuing.
     * The component must register an eventBus consumer at EventBusAddresses.Client.messages(clientId)
     * to receive the published messages.
     * @param clientId Internal client identifier
     * @param topicFilter MQTT topic filter (with wildcards)
     * @param qos QoS level (0, 1, or 2)
     * @param sendRetained If true, deliver currently retained messages matching the filter to the
     *                    client's eventBus consumer. Mirrors MQTT v5 retainHandling=0. Default is
     *                    false to preserve existing callers' behavior.
     */
    fun subscribeInternalClient(
        clientId: String,
        topicFilter: String,
        qos: Int,
        sendRetained: Boolean = false
    ) {
        logger.fine { "Internal client '$clientId' subscribing to topicFilter='$topicFilter' with QoS $qos (sendRetained=$sendRetained)" }

        // Subscribe using normal subscription mechanism
        subscriptionManager.subscribe(clientId, topicFilter, qos)
        logger.finer("Subscription registered: client='$clientId' topicFilter='$topicFilter'")

        // Update topic-node mapping for cluster awareness
        val localNodeId = Monster.getClusterNodeId(vertx)
        topicNodeMapping.addToSet(topicFilter, localNodeId)

        if (sendRetained) {
            messageHandler.findRetainedMessages(topicFilter, 0) { message -> // TODO: max must be configurable
                logger.finest { "Publish retained message [${message.topicName}] to internal client [$clientId]" }
                val effectiveMessage = if (qos < message.qosLevel) message.cloneWithNewQoS(qos) else message
                sendMessageToClient(clientId, effectiveMessage)
            }.onComplete {
                logger.finest { "Retained messages published to internal client [$clientId]: ${it.result()}" }
            }
        }
    }

    /**
     * Unsubscribe an internal client from an MQTT topic.
     * @param clientId Internal client identifier
     * @param topicFilter MQTT topic filter to unsubscribe from
     */
    fun unsubscribeInternalClient(clientId: String, topicFilter: String) {
        logger.fine { "Internal client '$clientId' unsubscribing from '$topicFilter'" }

        // Unsubscribe using normal subscription mechanism
        subscriptionManager.unsubscribe(clientId, topicFilter)

        removeOwnRouteIfUnused(topicFilter)
    }

    /**
     * Unregister an internal client completely.
     * The client must have already unsubscribed from all topics before calling this.
     * Called when the internal client is being shut down.
     */
    fun unregisterInternalClient(clientId: String) {
        logger.fine { "Unregistering internal client '$clientId'" }
        // No special cleanup needed - internal clients are treated like regular MQTT clients
    }

    /**
     * Publish bulk messaging metrics to MQTT $SYS topic.
     * Shows per-second rates for messages flushed to clients and nodes.
     */
    private fun publishBulkMessagingMetrics() {
        val nodeName = Monster.getClusterNodeId(vertx)
        val currentTime = System.currentTimeMillis()
        val timeDeltaMs = currentTime - lastBulkMessagingMetricsTime
        val timeDeltaSec = if (timeDeltaMs > 0) timeDeltaMs / 1000.0 else 1.0

        val currentClientsAdded = bulkMessagingClientsAdded.get()
        val currentClientsFlushed = bulkMessagingClientsFlushed.get()
        val currentNodesAdded = bulkMessagingNodesAdded.get()
        val currentNodesFlushed = bulkMessagingNodesFlushed.get()

        val clientsAddedDelta = currentClientsAdded - lastBulkMessagingClientsAdded
        val clientsFlushedDelta = currentClientsFlushed - lastBulkMessagingClientsFlushed
        val nodesAddedDelta = currentNodesAdded - lastBulkMessagingNodesAdded
        val nodesFlushedDelta = currentNodesFlushed - lastBulkMessagingNodesFlushed

        val clientsAddedPerSec = (clientsAddedDelta / timeDeltaSec).toLong()
        val clientsFlushedPerSec = (clientsFlushedDelta / timeDeltaSec).toLong()
        val nodesAddedPerSec = (nodesAddedDelta / timeDeltaSec).toLong()
        val nodesFlushedPerSec = (nodesFlushedDelta / timeDeltaSec).toLong()

        lastBulkMessagingMetricsTime = currentTime
        lastBulkMessagingClientsAdded = currentClientsAdded
        lastBulkMessagingClientsFlushed = currentClientsFlushed
        lastBulkMessagingNodesAdded = currentNodesAdded
        lastBulkMessagingNodesFlushed = currentNodesFlushed

        val clientBuffersCount = clientBulkBuffer.size
        val nodeBuffersCount = nodeBulkBuffer.size
        var totalClientMessages = 0L
        var totalNodeMessages = 0L

        clientBulkBuffer.values.forEach { buffer ->
            totalClientMessages += buffer.messages.size
        }
        nodeBulkBuffer.values.forEach { buffer ->
            totalNodeMessages += buffer.messages.size
        }

        val metricsJson = buildString {
            append("{")
            append("\"clientAddedPerSec\":$clientsAddedPerSec,")
            append("\"clientFlushedPerSec\":$clientsFlushedPerSec,")
            append("\"nodeAddedPerSec\":$nodesAddedPerSec,")
            append("\"nodeFlushedPerSec\":$nodesFlushedPerSec,")
            append("\"clientBuffers\":$clientBuffersCount,")
            append("\"nodeBuffers\":$nodeBuffersCount,")
            append("\"bufferedClientMessages\":$totalClientMessages,")
            append("\"bufferedNodeMessages\":$totalNodeMessages")
            append("}")
        }

        try {
            val message = BrokerMessage("", "\$SYS/brokers/$nodeName/messaging", metricsJson)
            publishMessage(message)
        } catch (e: Exception) {
            logger.finer("Error publishing bulk messaging metrics: ${e.message}")
        }
    }

    /**
     * Shutdown the session handler and worker pool.
     * Called when the verticle stops.
     */
    fun shutdown() {
        logger.info("Shutting down SessionHandler...")
        val startTime = System.currentTimeMillis()

        try {
            // Cancel periodic timers
            if (bulkFlushTimerId >= 0) {
                vertx.cancelTimer(bulkFlushTimerId)
                logger.finer("Cancelled bulk flush timer")
            }
            if (bulkMessagingMetricsTimerId >= 0) {
                vertx.cancelTimer(bulkMessagingMetricsTimerId)
                logger.finer("Cancelled bulk messaging metrics timer")
            }
            if (publishBatchFlushTimerId >= 0) {
                vertx.cancelTimer(publishBatchFlushTimerId)
                logger.finer("Cancelled publish batch flush timer")
            }
            if (publishWorkerLogTimerId >= 0) {
                vertx.cancelTimer(publishWorkerLogTimerId)
                logger.finer("Cancelled worker log timer")
            }

            // Final worker load log before shutdown
            if (publishWorkerPool != null) {
                logger.info("Final worker load before shutdown:")
                publishWorkerPool?.logWorkerLoad()
            }

            // Shutdown worker pool
            if (publishWorkerPool != null) {
                logger.info("Shutting down worker pool...")
                publishWorkerPool?.shutdown()
            }

            val duration = System.currentTimeMillis() - startTime
            logger.info("SessionHandler shutdown complete (${duration}ms)")
        } catch (e: Exception) {
            logger.severe("Error during SessionHandler shutdown: ${e.message}")
            e.printStackTrace()
        }
    }
}
