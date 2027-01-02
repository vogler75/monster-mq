package at.rocworks.bus

import at.rocworks.Monster
import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.data.TopicTree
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
import io.zenoh.qos.Reliability
import io.zenoh.sample.Sample
import io.zenoh.sample.SampleKind
import io.zenoh.query.Query
import java.time.Instant
import java.util.UUID
import java.util.concurrent.Callable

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
    private val allow = zenohConfig.getJsonArray("Allow")?.map { it.toString() } ?: listOf("#")
    private val deny = zenohConfig.getJsonArray("Deny")?.map { it.toString() } ?: listOf("\$SYS/#")
    private val dedupConfig = zenohConfig.getJsonObject("Deduplication", JsonObject())
    private val cacheSize = dedupConfig.getInteger("CacheSize", 100_000)
    private val ttlMs = dedupConfig.getLong("TtlSeconds", 300L) * 1_000L
    private val queryLimits = ZenohQueryHandler.Limits(zenohConfig.getJsonObject("Queries", JsonObject()))

    private val requireConnection = zenohConfig.getBoolean("RequireConnection", false)

    private val sender = ZenohSender(ZenohSender.Limits(zenohConfig.getJsonObject("Publish", JsonObject())), logger, ::send)

    @Volatile private var connection: ZenohConnection? = null
    private val publishWarning = RateLimitedWarning(logger)
    private val rejectedSampleWarning = RateLimitedWarning(logger)
    private val consumeWarning = RateLimitedWarning(logger)
    @Volatile private var callback: ((BrokerMessage) -> Unit)? = null

    private val instanceId = UUID.randomUUID().toString()
    private val startTime = Instant.now()
    private val foreignInstances = SeenMessages(maxSize = 1_000, ttlMs = Long.MAX_VALUE)

    private val seenMessages = SeenMessages(cacheSize, ttlMs)

    init {
        require(brokerId.isNotBlank()) { "NodeName must not be blank when Zenoh is enabled" }
        require(cacheSize > 0) { "Zenoh.Deduplication.CacheSize must be greater than zero" }
        require(ttlMs > 0) { "Zenoh.Deduplication.TtlSeconds must be greater than zero" }
        require(localPrefix.none { it == '+' || it == '#' }) { "Zenoh.LocalPrefix must not contain wildcards" }
        require(remotePrefix.none { it in "*$?#" }) { "Zenoh.RemotePrefix must not contain any of * $ ? #" }
    }

    override fun start(startPromise: Promise<Void>) {
        val allowFilters = allowFilters()
        // Without the filters covered by another one
        val subscriptionFilters = ZenohTopicMapper.minimalFilters(allowFilters)
        val subscriptionKeys = subscriptionFilters
            .map { KeyExpr.tryFrom(ZenohTopicMapper.subscriptionKey(it, localPrefix, remotePrefix)!!) }
        // An invalid configuration is an error at startup, in contrast to an unreachable network
        sessionConfig.create()

        val opening = ZenohConnection(
            "as [$brokerId] in [${sessionConfig.mode}] mode to ${sessionConfig.endpointNames} using $subscriptionKeys",
            open = { Zenoh.open(sessionConfig.create()) },
            setUp = { session -> declare(session, allowFilters, subscriptionFilters, subscriptionKeys) },
            reason = sessionConfig::reason,
            logger
        )
        connection = opening
        sender.start()
        opening.start().onComplete { result ->
            if (result.succeeded() || !requireConnection) startPromise.tryComplete()
            else {
                // Vert.x does not call stop after a failed start
                sender.close()
                opening.close()
                startPromise.tryFail("Unable to start Zenoh federation: ${sessionConfig.reason(result.cause())}")
            }
        }
        // An address that does not answer must not delay the start of the broker
        if (!requireConnection) vertx.setTimer(FIRST_ATTEMPT_MS) { startPromise.tryComplete() }
    }

    private fun declare(
        session: Session, allowFilters: List<String>, subscriptionFilters: List<String>, subscriptionKeys: List<KeyExpr>
    ): AutoCloseable {
        val queryHandler = ZenohQueryHandler(
            brokerId, instanceId, localPrefix, remotePrefix, allowFilters, ::isAllowed, currentValueStores, queryLimits, logger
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
                    if (subscriptionKeys.indexOfFirst { it.intersects(query.keyExpr) } == index) queryHandler.handle(query)
                    else query.close()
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

    /** The Allow filters limited to LocalPrefix. */
    private fun allowFilters(): List<String> = allow.mapNotNull { filter ->
        ZenohTopicMapper.restrictToPrefix(filter, localPrefix)
            // A filter that is exactly LocalPrefix has no key if RemotePrefix is empty
            ?.takeIf { ZenohTopicMapper.subscriptionKey(it, localPrefix, remotePrefix) != null }
            .also { if (it == null) logger.warning("Zenoh.Allow filter [$filter] matches nothing below LocalPrefix [$localPrefix] and is ignored") }
    }

    override fun stop(stopPromise: Promise<Void>) {
        vertx.executeBlocking(Callable<Void?> {
            sender.close()
            connection?.close()
            null
        }).onComplete { stopPromise.complete() }
    }

    override fun subscribeToMessageBus(callback: (BrokerMessage) -> Unit): Future<Void> {
        this.callback = callback
        return Future.succeededFuture()
    }

    override fun publishMessageToBus(message: BrokerMessage, onSent: () -> Unit) {
        if (connection?.session == null || !isAllowed(message.topicName)) return
        val zenohKey = ZenohTopicMapper.mapToZenohKey(message.topicName, localPrefix, remotePrefix) ?: return
        remember(MessageStamp.linkId(message))
        sender.offer(ZenohSender.Item(zenohKey, message, onSent))
    }

    private fun send(item: ZenohSender.Item, control: CongestionControl) {
        try {
            val session = connection?.session ?: return
            val options = PutOptions().apply {
                encoding = Encoding.APPLICATION_OCTET_STREAM
                reliability = Reliability.RELIABLE
                congestionControl = control
                attachment = ZBytes.from(ZenohMessageEnvelope.encode(brokerId, instanceId, item.message))
            }
            session.put(KeyExpr.tryFrom(item.key), ZBytes.from(item.message.payload), options)
            // Without a link Zenoh takes the message but sends it to nobody
            if (connection?.isLinked == true) item.onSent()
        } catch (error: Throwable) {
            // The thread of the sender must survive any problem with a single message
            publishWarning.warn { "Failed to publish [${item.message.topicName}] to Zenoh: ${error.message}" }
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
            if (decoded.instance == null) decoded.message.stamp = sample.timestamp?.let(MessageStamp::of)
            if (decoded.instance == instanceId || !remember(MessageStamp.linkId(decoded.message))) return
            if (decoded.origin == brokerId) checkNodeName(decoded)
            // Not vertx.runOnContext: it uses a new context for each thread of Zenoh, which changes the order
            context.runOnContext { callback?.invoke(decoded.message) }
        } catch (error: Exception) {
            consumeWarning.warn { "Failed to consume Zenoh sample: ${error.message}" }
        }
    }

    private fun checkNodeName(decoded: ZenohMessageEnvelope.Decoded) {
        // An older message can come from the previous run of this broker
        if (decoded.message.time.isBefore(startTime) || !foreignInstances.add(decoded.instance.orEmpty())) return
        logger.warning("Another broker in the Zenoh network uses the NodeName [$brokerId] too. Every broker needs its own NodeName")
    }

    private fun isAllowed(topic: String): Boolean =
        allow.any { TopicTree.matches(it, topic) } && deny.none { TopicTree.matches(it, topic) }

    override fun rememberMessageUuid(messageUuid: String): Boolean = remember(messageUuid)

    private fun remember(messageUuid: String): Boolean = seenMessages.add(messageUuid)

    private companion object {
        const val DEFAULT_REMOTE_PREFIX = "monstermq/mqtt"
        const val FIRST_ATTEMPT_MS = 5_000L

        /** Retained messages come first, so they win over the last values of the archive groups. */
        fun deployedStores(): List<IMessageStore> = listOfNotNull(Monster.getRetainedStore()) +
            Monster.getArchiveHandler()?.getDeployedArchiveGroups()?.values.orEmpty().mapNotNull { it.lastValStore }
    }
}
