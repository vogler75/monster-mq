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
import io.vertx.core.json.JsonArray
import io.zenoh.Config
import io.zenoh.Session
import io.zenoh.Zenoh
import io.zenoh.bytes.Encoding
import io.zenoh.bytes.ZBytes
import io.zenoh.handlers.Callback
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.pubsub.CallbackSubscriber
import io.zenoh.pubsub.PutOptions
import io.zenoh.qos.Reliability
import io.zenoh.sample.Sample
import io.zenoh.sample.SampleKind
import io.zenoh.query.CallbackQueryable
import io.zenoh.query.Query
import java.util.concurrent.Callable

class MessageBusZenoh(
    private val brokerId: String,
    private val zenohConfig: JsonObject,
    private val currentValueStores: () -> List<IMessageStore> = ::deployedStores
) : AbstractVerticle(), IMessageBus {
    override val isExternalTransport: Boolean = true

    private val logger = Utils.getLogger(this::class.java)
    private val mode = zenohConfig.getString("Mode", "peer").lowercase()
    private val endpoints = zenohConfig.getJsonArray("Connect")?.map { it.toString() } ?: emptyList()
    private val remotePrefix = (zenohConfig.getString("RemotePrefix") ?: DEFAULT_REMOTE_PREFIX).trim('/')
    private val localPrefix = zenohConfig.getString("LocalPrefix", "").trim('/')
    private val allow = zenohConfig.getJsonArray("Allow")?.map { it.toString() } ?: listOf("#")
    private val deny = zenohConfig.getJsonArray("Deny")?.map { it.toString() } ?: listOf("\$SYS/#")
    private val dedupConfig = zenohConfig.getJsonObject("Deduplication", JsonObject())
    private val cacheSize = dedupConfig.getInteger("CacheSize", 100_000)
    private val ttlMs = dedupConfig.getLong("TtlSeconds", 300L) * 1_000L
    private val queryLimits = ZenohQueryHandler.Limits(zenohConfig.getJsonObject("Queries", JsonObject()))

    private var session: Session? = null
    private var queryHandler: ZenohQueryHandler? = null
    private val subscribers = mutableListOf<CallbackSubscriber>()
    private val queryables = mutableListOf<CallbackQueryable>()
    private val publishWarning = RateLimitedWarning(logger)
    private val rejectedSampleWarning = RateLimitedWarning(logger)
    private val consumeWarning = RateLimitedWarning(logger)
    @Volatile private var callback: ((BrokerMessage) -> Unit)? = null

    private val seenMessages = SeenMessages(cacheSize, ttlMs)

    init {
        require(brokerId.isNotBlank()) { "NodeName must not be blank when Zenoh is enabled" }
        require(mode in setOf("client", "peer")) { "Zenoh.Mode must be client or peer" }
        require(cacheSize > 0) { "Zenoh.Deduplication.CacheSize must be greater than zero" }
        require(ttlMs > 0) { "Zenoh.Deduplication.TtlSeconds must be greater than zero" }
        require(localPrefix.none { it == '+' || it == '#' }) { "Zenoh.LocalPrefix must not contain wildcards" }
        require(remotePrefix.none { it in "*$?#" }) { "Zenoh.RemotePrefix must not contain any of * $ ? #" }
        if (mode == "client") require(endpoints.isNotEmpty()) { "Zenoh.Connect requires at least one locator in client mode" }
    }

    override fun start(startPromise: Promise<Void>) {
        vertx.executeBlocking(Callable<Void?> {
            val configJson = JsonObject().put("mode", mode)
            if (endpoints.isNotEmpty()) {
                val endpointsArray = JsonArray()
                endpoints.forEach { endpointsArray.add(it) }
                configJson.put("connect", JsonObject().put("endpoints", endpointsArray))
            }
            val config = Config.fromJson(configJson.encode())
            val opened = Zenoh.open(config)
            try {
                val allowFilters = allowFilters()
                // Without the filters covered by another one
                val subscriptionFilters = ZenohTopicMapper.minimalFilters(allowFilters)
                val subscriptionKeys = subscriptionFilters
                    .map { ZenohTopicMapper.subscriptionKey(it, localPrefix, remotePrefix)!! }

                val declaredSubscribers = subscriptionKeys.mapIndexed { index, key ->
                    // Zenoh delivers a sample once per matching subscriber, so only the first matching one handles it
                    val isOwner = { topic: String ->
                        subscriptionFilters.size == 1 || subscriptionFilters.indexOfFirst { TopicTree.matches(it, topic) } == index
                    }
                    opened.declareSubscriber(KeyExpr.tryFrom(key), Callback<Sample> { sample -> handleSample(sample, isOwner) })
                }
                
                val handler = ZenohQueryHandler(
                    brokerId, localPrefix, remotePrefix, allowFilters, ::isAllowed, currentValueStores, queryLimits, logger
                )
                queryHandler = handler
                val queryableKeys = subscriptionKeys.map { KeyExpr.tryFrom(it) }
                val declaredQueryables = queryableKeys.mapIndexed { index, key ->
                    // Zenoh hands a query to every queryable it overlaps, but the first one answers for all filters
                    opened.declareQueryable(key, Callback<Query> { query ->
                        if (queryableKeys.indexOfFirst { it.intersects(query.keyExpr) } == index) handler.handle(query)
                        else query.close()
                    })
                }

                session = opened
                subscribers.addAll(declaredSubscribers)
                queryables.addAll(declaredQueryables)
            } catch (error: Exception) {
                queryHandler?.close()
                opened.close()
                throw error
            }
            null
        }).onSuccess {
            logger.info("Zenoh federation connected as [$brokerId] in [$mode] mode to $endpoints using ${subscribers.map { it.keyExpr }}")
            startPromise.complete()
        }.onFailure { error ->
            startPromise.fail("Unable to start Zenoh federation: ${error.message}")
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
            subscribers.forEach { it.close() }
            subscribers.clear()
            queryables.forEach { it.close() }
            queryables.clear()
            // Before the session, so that the open queries still get an answer
            queryHandler?.close()
            session?.close()
            session = null
            null
        }).onComplete { stopPromise.complete() }
    }

    override fun subscribeToMessageBus(callback: (BrokerMessage) -> Unit): Future<Void> {
        this.callback = callback
        return Future.succeededFuture()
    }

    override fun publishMessageToBus(message: BrokerMessage) {
        if (!isAllowed(message.topicName)) return
        val zenohKey = ZenohTopicMapper.mapToZenohKey(message.topicName, localPrefix, remotePrefix) ?: return
        remember(message.messageUuid)

        try {
            val options = PutOptions().apply {
                encoding = Encoding.APPLICATION_OCTET_STREAM
                reliability = Reliability.RELIABLE
                attachment = ZBytes.from(ZenohMessageEnvelope.encode(brokerId, message))
            }
            session?.put(KeyExpr.tryFrom(zenohKey), ZBytes.from(message.payload), options)
        } catch (error: Exception) {
            publishWarning.warn { "Failed to publish [${message.topicName}] to Zenoh: ${error.message}" }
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
            if (decoded.origin == brokerId || !remember(decoded.message.messageUuid)) return
            vertx.runOnContext { callback?.invoke(decoded.message) }
        } catch (error: Exception) {
            consumeWarning.warn { "Failed to consume Zenoh sample: ${error.message}" }
        }
    }

    private fun isAllowed(topic: String): Boolean =
        allow.any { TopicTree.matches(it, topic) } && deny.none { TopicTree.matches(it, topic) }

    override fun rememberMessageUuid(messageUuid: String): Boolean = remember(messageUuid)

    private fun remember(messageUuid: String): Boolean = seenMessages.add(messageUuid)

    private companion object {
        const val DEFAULT_REMOTE_PREFIX = "monstermq/mqtt"

        /** Retained messages come first, so they win over the last values of the archive groups. */
        fun deployedStores(): List<IMessageStore> = listOfNotNull(Monster.getRetainedStore()) +
            Monster.getArchiveHandler()?.getDeployedArchiveGroups()?.values.orEmpty().mapNotNull { it.lastValStore }
    }
}
