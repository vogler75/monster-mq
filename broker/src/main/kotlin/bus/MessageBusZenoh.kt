package at.rocworks.bus

import at.rocworks.Monster
import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.data.MessageOrigin
import at.rocworks.data.TopicTree
import at.rocworks.peerlink.SessionTimes
import at.rocworks.stores.IMessageStore
import io.vertx.core.AbstractVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.json.JsonObject
import io.zenoh.Session
import io.zenoh.Zenoh
import io.zenoh.bytes.Encoding
import io.zenoh.bytes.ZBytes
import io.zenoh.handlers.Callback
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.pubsub.PutOptions
import io.zenoh.qos.CongestionControl
import io.zenoh.qos.Priority
import io.zenoh.qos.Reliability
import io.zenoh.sample.Sample
import io.zenoh.sample.SampleKind
import io.zenoh.query.Query
import java.time.Instant
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit

class MessageBusZenoh(
    private val brokerId: String,
    private val zenohConfig: JsonObject,
    private val currentValueStores: () -> List<IMessageStore> = ::deployedStores
) : AbstractVerticle(), IMessageBus {
    override val isExternalTransport: Boolean = true

    private val logger = Utils.getLogger(this::class.java)
    private val sessionConfig = ZenohSessionConfig(zenohConfig)
    private val remotePrefix = (zenohConfig.getString("RemotePrefix") ?: DEFAULT_REMOTE_PREFIX).trim('/')
    private val localPrefix = zenohConfig.getString("LocalPrefix", "").trim('/')
    private val allow = topicFilters("Allow", "#")
    private val deny = topicFilters("Deny", "\$SYS/#")
    private val dedupConfig = zenohConfig.getJsonObject("Deduplication", JsonObject())
    private val cacheSize = dedupConfig.getInteger("CacheSize", 100_000)
    private val ttlMs = dedupConfig.getLong("TtlSeconds", 300L) * 1_000L
    private val queryLimits = ZenohQueryHandler.Limits(zenohConfig.getJsonObject("Queries", JsonObject()))

    private val requireConnection = zenohConfig.getBoolean("RequireConnection", false)

    @Volatile private var connection: ZenohConnection? = null
    private val links = ZenohLinks(isClient = sessionConfig.mode == "client")
    private val sender = ZenohSender(
        ZenohSender.Limits(zenohConfig.getJsonObject("Publish", JsonObject())), logger, links, sessionConfig.maxBlockMs, ::send
    )
    private val publishWarning = RateLimitedWarning(logger)
    private val rejectedSampleWarning = RateLimitedWarning(logger)
    private val consumeWarning = RateLimitedWarning(logger)
    /** What the broker does with a message. The messages wait until it has loaded its sessions. */
    private val callback = CompletableFuture<(BrokerMessage) -> Unit>()

    private val instanceId = UUID.randomUUID().toString()
    private val startTime = Instant.now()
    // Not once per foreign instance: the sender chooses that id, so it could flood the log
    private val nodeNameWarning = RateLimitedWarning(logger, intervalMs = 600_000)

    // One thread, so that messages keep their order. Applying a message can block, so no event loop is used
    private val receiver = Executors.newSingleThreadExecutor { Thread(it, "zenoh-receiver").apply { isDaemon = true } }
    // If the broker is too slow, the network has to wait instead of filling up the memory
    private val receiveBudgetKb = Semaphore(MAX_RECEIVED_KB)

    init {
        require(brokerId.isNotBlank()) { "NodeName must not be blank when Zenoh is enabled" }
        require(cacheSize > 0) { "Zenoh.Deduplication.CacheSize must be greater than zero" }
        require(ttlMs > 0) { "Zenoh.Deduplication.TtlSeconds must be greater than zero" }
        require(localPrefix.none { it == '+' || it == '#' }) { "Zenoh.LocalPrefix must not contain wildcards" }
        require(remotePrefix.none { it in "*$?#" }) { "Zenoh.RemotePrefix must not contain any of * $ ? #" }
    }

    override val copies = MessageCopies("/zenoh/$brokerId", cacheSize, ttlMs)
    override val isCongested: Boolean get() = sender.isCongested

    override fun start(startPromise: Promise<Void>) {
        // Without the filters covered by another one
        val subscriptionFilters = ZenohTopicMapper.minimalFilters(federatedFilters)
        val subscriptionKeys = subscriptionFilters
            .map { KeyExpr.tryFrom(ZenohTopicMapper.subscriptionKey(it, localPrefix, remotePrefix)!!) }
        // An invalid configuration is an error at startup, in contrast to an unreachable network
        sessionConfig.create()
        if (sessionConfig.refusesConnections) {
            logger.warning("Zenoh.User is set without a dictionary_file in Zenoh.Config.transport.auth.usrpwd: other nodes cannot connect to this peer, only it to them")
        }

        val opening = ZenohConnection(
            "as [$brokerId] in [${sessionConfig.mode}] mode to ${sessionConfig.endpointNames} using $subscriptionKeys",
            open = { Zenoh.open(sessionConfig.create()) },
            setUp = { session -> declare(session, subscriptionFilters, subscriptionKeys) },
            reason = sessionConfig::reason,
            links,
            logger,
            retry = !requireConnection
        )
        connection = opening
        sender.start()
        opening.start().onComplete { result ->
            if (result.succeeded() || !requireConnection) startPromise.tryComplete()
            else {
                // Vert.x does not call stop after a failed start
                close()
                startPromise.tryFail("Unable to start Zenoh federation: ${sessionConfig.reason(result.cause())}")
            }
        }
        // An address that does not answer must not delay the start of the broker
        if (!requireConnection) vertx.setTimer(FIRST_ATTEMPT_MS) { startPromise.tryComplete() }
    }

    private fun declare(session: Session, subscriptionFilters: List<String>, subscriptionKeys: List<KeyExpr>): AutoCloseable {
        val queryHandler = ZenohQueryHandler(
            brokerId, instanceId, localPrefix, remotePrefix, federatedFilters, ::isAllowed, currentValueStores, queryLimits, logger
        )
        try {
            val subscribers = subscriptionKeys.mapIndexed { index, key ->
                // Zenoh delivers a sample once per matching subscriber, so only the first matching one handles it
                val isOwner = { topic: String ->
                    subscriptionFilters.size == 1 || subscriptionFilters.indexOfFirst { TopicTree.matches(it, topic) } == index
                }
                session.declareSubscriber(key, Callback<Sample> { sample -> handleSample(sample, isOwner) })
            }
            val queryables = subscriptionKeys.mapIndexed { index, key ->
                // Zenoh hands a query to every queryable it overlaps, but the first one answers for all filters
                session.declareQueryable(key, Callback<Query> { query ->
                    queryHandler.handle(query) { queryKey -> subscriptionKeys.indexOfFirst { it.intersects(queryKey) } == index }
                })
            }
            return AutoCloseable {
                subscribers.forEach { it.close() }
                queryables.forEach { it.close() }
                // Before the session, so that the open queries still get an answer
                queryHandler.close()
            }
        } catch (error: Exception) {
            queryHandler.close()
            throw error
        }
    }

    /** An invalid filter never matches. In Deny it would silently let the topics through, so it stops the broker. */
    private fun topicFilters(setting: String, default: String): List<String> {
        val filters = zenohConfig.getJsonArray(setting) ?: return listOf(default)
        return filters.map { filter ->
            // YAML reads an unquoted # as the start of a comment, which leaves an empty entry
            filter?.toString().orEmpty().also {
                try {
                    ZenohTopicMapper.requireValidFilter(it)
                } catch (error: IllegalArgumentException) {
                    throw IllegalArgumentException("Zenoh.$setting: ${error.message}")
                }
            }
        }
    }

    /** The Allow filters limited to LocalPrefix. */
    override val federatedFilters: List<String> by lazy {
        allow.mapNotNull { filter ->
            ZenohTopicMapper.restrictToPrefix(filter, localPrefix)
                // A filter that is exactly LocalPrefix has no key if RemotePrefix is empty
                ?.takeIf { ZenohTopicMapper.subscriptionKey(it, localPrefix, remotePrefix) != null }
                .also { if (it == null) logger.warning("Zenoh.Allow filter [$filter] matches nothing below LocalPrefix [$localPrefix] and is ignored") }
        }
    }

    override fun stop(stopPromise: Promise<Void>) {
        vertx.executeBlocking(Callable { close() }).onComplete { stopPromise.complete() }
    }

    override fun close() {
        val isIdle = sender.close()
        // A callback that waits for the receiver would keep the session from closing
        receiveBudgetKb.release(MAX_RECEIVED_KB)
        // Only if the broker stops before it was ready
        callback.complete {}
        receiver.shutdown()
        receiver.awaitTermination(2, TimeUnit.SECONDS)
        // A session that is closed while it sends a message crashes the JVM
        if (isIdle) connection?.close()
    }

    override fun subscribeToMessageBus(callback: (BrokerMessage) -> Unit): Future<Void> {
        this.callback.complete(callback)
        return Future.succeededFuture()
    }

    override fun publishMessageToBus(message: BrokerMessage, onSent: () -> Unit) {
        if (connection?.session == null || !isAllowed(message.topicName)) return
        val zenohKey = ZenohTopicMapper.mapToZenohKey(message.topicName, localPrefix, remotePrefix) ?: return
        if (!ZenohTopicMapper.isShortEnough(zenohKey)) {
            publishWarning.warn { "Not published to Zenoh, because the key for the topic [${message.topicName.take(100)}...] is longer than 65,535 bytes" }
            return
        }
        sender.offer(ZenohSender.Item(zenohKey, message, onSent = onSent))
    }

    private fun send(item: ZenohSender.Item, control: CongestionControl, importance: Priority): Boolean {
        try {
            val session = connection?.session ?: return false
            val options = PutOptions().apply {
                encoding = Encoding.APPLICATION_OCTET_STREAM
                reliability = Reliability.RELIABLE
                congestionControl = control
                priority = importance
                attachment = ZBytes.from(ZenohMessageEnvelope.encode(brokerId, instanceId, item.message))
            }
            session.put(KeyExpr.tryFrom(item.key), ZBytes.from(item.message.payload), options)
            return true
        } catch (error: Throwable) {
            // The thread of the sender must survive any problem with a single message
            publishWarning.warn { "Failed to publish [${item.message.topicName}] to Zenoh: ${error.message}" }
            return false
        }
    }

    private fun handleSample(sample: Sample, isOwner: (String) -> Boolean) {
        try {
            val key = sample.keyExpr.toString()
            val topic = ZenohTopicMapper.mapToMqttTopic(key, localPrefix, remotePrefix)
            if (topic == null) {
                rejectedSampleWarning.warn { "Rejected Zenoh sample with key [$key]: it does not map to a valid MQTT topic" }
                return
            }
            if (!isAllowed(topic) || !isOwner(topic)) return

            val decoded = if (sample.kind == SampleKind.DELETE) {
                // MQTT clears a retained message with an empty retained publication
                ZenohMessageEnvelope.nativeMessage(topic, ByteArray(0), isRetain = true)
            } else {
                ZenohMessageEnvelope.decode(topic, sample.payload.toBytes(), sample.attachment?.toBytes())
            }
            if (decoded.instance == instanceId) return
            val message = decoded.message
            message.origin = if (decoded.instance == null) {
                // Every broker derives the same origin from the time of the router
                sample.timestamp?.let { MessageOrigin("/native/${SessionTimes.hashId(key)}", it.ntpValue()) }
            } else if (decoded.topicName != topic) {
                // With other prefixes here than on the sending broker, PeerLink never delivers a copy for this topic
                message.origin?.run { copy(source = "/mounted/$source") }
            } else message.origin
            if (decoded.origin == brokerId) checkNodeName(message)
            deliver(message)
        } catch (error: Exception) {
            consumeWarning.warn { "Failed to consume Zenoh sample: ${error.message}" }
        }
    }

    private fun deliver(message: BrokerMessage) {
        val kb = (message.payload.size / 1024 + 1).coerceAtMost(MAX_RECEIVED_KB)
        receiveBudgetKb.acquire(kb)
        try {
            receiver.execute {
                try {
                    callback.join()(message)
                } catch (error: Exception) {
                    consumeWarning.warn { "Failed to process [${message.topicName}] from Zenoh: $error" }
                } finally {
                    receiveBudgetKb.release(kb)
                }
            }
        } catch (_: RejectedExecutionException) {
            receiveBudgetKb.release(kb)
        }
    }

    private fun checkNodeName(message: BrokerMessage) {
        // An older message can come from the previous run of this broker
        if (message.time.isBefore(startTime)) return
        nodeNameWarning.warn { "Another broker in the Zenoh network uses the NodeName [$brokerId] too. Every broker needs its own NodeName" }
    }

    private fun isAllowed(topic: String): Boolean =
        allow.any { TopicTree.matches(it, topic) } && deny.none { TopicTree.matches(it, topic) }

    override fun isFederated(topicName: String): Boolean =
        isAllowed(topicName) && (localPrefix.isEmpty() || topicName == localPrefix || topicName.startsWith("$localPrefix/"))

    private companion object {
        const val DEFAULT_REMOTE_PREFIX = "monstermq/mqtt"
        const val FIRST_ATTEMPT_MS = 5_000L
        const val MAX_RECEIVED_KB = 64 * 1024

        /** Retained messages come first, so they win over the last values of the archive groups. */
        fun deployedStores(): List<IMessageStore> = listOfNotNull(Monster.getRetainedStore()) +
            Monster.getArchiveHandler()?.getDeployedArchiveGroups()?.values.orEmpty().mapNotNull { it.lastValStore }
    }
}
