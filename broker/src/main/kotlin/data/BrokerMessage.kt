package at.rocworks.data

import at.rocworks.Utils
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.Json
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttWill
import io.vertx.mqtt.messages.MqttPublishMessage
import java.io.Serializable
import java.time.Instant
import java.util.*
import java.util.concurrent.atomic.AtomicInteger

data class PeerForward(
    val sourceNode: String,
    val clientId: String,
    val username: String? = null,
    val timeNs: Long = 0L,
    val epoch: Long = 0L,
    val offset: Long = 0L,
    val dup: Boolean = false,
    val will: Boolean = false,
    val snapshot: Boolean = false
) : Serializable

/**
 * Identifies a message on all links between brokers, so that its copies can be recognized.
 *
 * @param source who has published the message: a broker or the key of a native Zenoh application. For a broker with
 *   PeerLink it is the NodeId, which may be followed by / and the epoch of its log. Any other source starts with /
 * @param number increases with every message of the source, so it also tells which of two messages is newer
 */
data class MessageOrigin(val source: String, val number: Long) {
    /** The PeerLink NodeId of the publisher, or null if it has none. */
    val nodeId: String? get() = source.substringBefore('/').ifEmpty { null }
}

class BrokerMessage(
    var messageUuid: String = Utils.getUuid(),
    val messageId: Int = 0,
    val topicName: String,
    val payload: ByteArray,
    val qosLevel: Int,
    val isRetain: Boolean,
    val isDup: Boolean = false,
    val isQueued: Boolean = false,
    val clientId: String,
    val senderId: String? = null,  // Optional sender identification for loop prevention
    val time: Instant = Instant.now(),
    // MQTT 5.0 properties
    val messageExpiryInterval: Long? = null,
    val payloadFormatIndicator: Int? = null,  // 0=unspecified, 1=UTF-8
    val contentType: String? = null,
    val responseTopic: String? = null,
    val correlationData: ByteArray? = null,
    // Ordered, duplicate keys allowed: forwarded unaltered and in order ([MQTT-3.3.2-17], [MQTT-3.3.2-18])
    val userProperties: List<Pair<String, String>>? = null,
    val originNodeId: String? = null,
    // PeerLink extensions
    val peer: PeerForward? = null,
    val peerSource: String? = null,
    val isWill: Boolean = false,
    val username: String? = null,
    // Outbound QoS 1/2 state of a queued message, read from the queue store: 0 = not sent yet,
    // 1 = PUBLISH sent with packet id messageId, 2 = PUBREC received (PUBREL pending)
    val deliveryStage: Int = 0,
    // Only set if several links can deliver the message to another broker
    @Transient var origin: MessageOrigin? = null,
    // Only while the message is routed, for a publisher that waits until it is stored
    @Transient var receipt: WriteReceipt? = null
): Serializable {
    
    init {
        // MQTT v5.0 Phase 8: Validate UTF-8 payload if Payload Format Indicator = 1
        if (payloadFormatIndicator == 1) {
            try {
                // Attempt to decode as UTF-8 - will throw if invalid
                val decodedString = String(payload, Charsets.UTF_8)
                // Re-encode and compare to detect invalid UTF-8 sequences
                val reencoded = decodedString.toByteArray(Charsets.UTF_8)
                if (!payload.contentEquals(reencoded)) {
                    Utils.getLogger(this::class.java).warning(
                        "Client [$clientId] Payload Format Indicator=1 (UTF-8) but payload contains invalid UTF-8 sequences"
                    )
                }
            } catch (e: Exception) {
                Utils.getLogger(this::class.java).warning(
                    "Client [$clientId] Payload Format Indicator=1 (UTF-8) but payload is not valid UTF-8: ${e.message}"
                )
            }
        }
    }
    
    companion object {
        // Disk queues contain serialized messages. This is the id that Java derived before the field origin was added
        private const val serialVersionUID = -1850992759868744140L

        fun getPayloadFromBase64(s: String): ByteArray = Base64.getDecoder().decode(s)

        /** User properties as a JSON array of [key, value] pairs, keeping order and duplicate keys. */
        fun userPropertiesToJson(props: List<Pair<String, String>>?): String? =
            props?.let { list ->
                io.vertx.core.json.JsonArray(list.map { io.vertx.core.json.JsonArray().add(it.first).add(it.second) }).encode()
            }

        /** Reads userPropertiesToJson output, and the JSON object format used by older versions. */
        fun userPropertiesFromJson(json: String?): List<Pair<String, String>>? {
            if (json.isNullOrBlank()) return null
            return try {
                when (val value = Json.decodeValue(json)) {
                    is io.vertx.core.json.JsonArray -> value.mapNotNull { pair ->
                        (pair as? io.vertx.core.json.JsonArray)?.takeIf { it.size() == 2 }
                            ?.let { it.getValue(0).toString() to (it.getValue(1)?.toString() ?: "") }
                    }
                    is io.vertx.core.json.JsonObject -> value.map.mapNotNull { (k, v) -> if (v != null) k to v.toString() else null }
                    else -> null
                }?.ifEmpty { null }
            } catch (e: Exception) {
                null
            }
        }
        
        // Helper function to extract MQTT v5 properties from MqttPublishMessage
        private fun extractProperties(message: MqttPublishMessage): MqttV5Properties =
            extractProperties(message.properties())

        // Shared by PUBLISH properties and Will Properties (MQTT 5.0 §3.1.3.2 uses the same ids)
        private fun extractProperties(props: io.netty.handler.codec.mqtt.MqttProperties?): MqttV5Properties {
            return MqttV5Properties(
                messageExpiryInterval = props?.getProperty(2)?.let { Utils.mqttUInt32(it.value()) },
                payloadFormatIndicator = props?.getProperty(1)?.value() as? Int,
                contentType = props?.getProperty(3)?.value() as? String,
                responseTopic = props?.getProperty(8)?.value() as? String,
                correlationData = props?.getProperty(9)?.value() as? ByteArray,
                userProperties = run {
                    val userProps = mutableListOf<Pair<String, String>>()
                    props?.listAll()?.forEach { p ->
                        if (p.propertyId() == 38) {
                            val value = p.value()
                            when (value) {
                                is io.netty.handler.codec.mqtt.MqttProperties.StringPair -> {
                                    userProps.add(value.key to value.value)
                                }
                                is java.util.ArrayList<*> -> {
                                    // User Properties can be returned as ArrayList of StringPairs
                                    value.forEach { item ->
                                        if (item is io.netty.handler.codec.mqtt.MqttProperties.StringPair) {
                                            userProps.add(item.key to item.value)
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if (userProps.isEmpty()) null else userProps.toList()
                }
            )
        }
    }
    
    // Helper data class to hold extracted MQTT v5 properties
    private data class MqttV5Properties(
        val messageExpiryInterval: Long?,
        val payloadFormatIndicator: Int?,
        val contentType: String?,
        val responseTopic: String?,
        val correlationData: ByteArray?,
        val userProperties: List<Pair<String, String>>?
    )
    
    constructor(clientId: String, message: MqttPublishMessage): this(
        Utils.getUuid(),
        if (message.messageId()<0) 0 else message.messageId(),
        message.topicName(),
        message.payload().bytes,
        message.qosLevel().value(),
        message.isRetain,
        message.isDup,
        false,
        clientId,
        senderId = clientId,  // MQTT v5: Track sender for noLocal filtering
        time = Instant.now(),
        // Parse MQTT v5.0 properties if present
        messageExpiryInterval = extractProperties(message).messageExpiryInterval,
        payloadFormatIndicator = extractProperties(message).payloadFormatIndicator,
        contentType = extractProperties(message).contentType,
        responseTopic = extractProperties(message).responseTopic,
        correlationData = extractProperties(message).correlationData,
        userProperties = extractProperties(message).userProperties
    )

    // Constructor with explicit topic name override (for Topic Alias resolution)
    constructor(clientId: String, message: MqttPublishMessage, topicNameOverride: String): this(
        Utils.getUuid(),
        if (message.messageId()<0) 0 else message.messageId(),
        topicNameOverride,  // Use override instead of message.topicName()
        message.payload().bytes,
        message.qosLevel().value(),
        message.isRetain,
        message.isDup,
        false,
        clientId,
        senderId = clientId,  // MQTT v5: Track sender for noLocal filtering
        time = Instant.now(),
        // Parse MQTT v5.0 properties if present
        messageExpiryInterval = extractProperties(message).messageExpiryInterval,
        payloadFormatIndicator = extractProperties(message).payloadFormatIndicator,
        contentType = extractProperties(message).contentType,
        responseTopic = extractProperties(message).responseTopic,
        correlationData = extractProperties(message).correlationData,
        userProperties = extractProperties(message).userProperties
    )

    constructor(clientId: String, message: MqttWill): this(clientId, message, extractProperties(message.willProperties))

    // Will message with its Will Properties (MQTT 5.0 §3.1.3.2: forwarded with the published will)
    private constructor(clientId: String, message: MqttWill, props: MqttV5Properties): this(
        Utils.getUuid(),
        0,
        message.willTopic,
        message.willMessageBytes,
        message.willQos,
        message.isWillRetain,
        false,
        false,
        clientId,
        messageExpiryInterval = props.messageExpiryInterval,
        payloadFormatIndicator = props.payloadFormatIndicator,
        contentType = props.contentType,
        responseTopic = props.responseTopic,
        correlationData = props.correlationData,
        userProperties = props.userProperties,
        isWill = true
    )

    constructor(clientId: String, topic: String, payload: String) : this(
        Utils.getUuid(),
        0,
        topic,
        payload.toByteArray(),
        0,
        false,
        false,
        false,
        clientId
    )

    fun copy(
        messageUuid: String = this.messageUuid,
        messageId: Int = this.messageId,
        topicName: String = this.topicName,
        payload: ByteArray = this.payload,
        qosLevel: Int = this.qosLevel,
        isRetain: Boolean = this.isRetain,
        isDup: Boolean = this.isDup,
        isQueued: Boolean = this.isQueued,
        clientId: String = this.clientId,
        senderId: String? = this.senderId,
        time: Instant = this.time,
        messageExpiryInterval: Long? = this.messageExpiryInterval,
        payloadFormatIndicator: Int? = this.payloadFormatIndicator,
        contentType: String? = this.contentType,
        responseTopic: String? = this.responseTopic,
        correlationData: ByteArray? = this.correlationData,
        userProperties: List<Pair<String, String>>? = this.userProperties,
        originNodeId: String? = this.originNodeId,
        peer: PeerForward? = this.peer,
        peerSource: String? = this.peerSource,
        isWill: Boolean = this.isWill,
        username: String? = this.username,
        deliveryStage: Int = this.deliveryStage,
        origin: MessageOrigin? = this.origin,
        receipt: WriteReceipt? = this.receipt
    ): BrokerMessage = BrokerMessage(
        messageUuid, messageId, topicName, payload, qosLevel, isRetain, isDup, isQueued, clientId, senderId, time,
        messageExpiryInterval, payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties, originNodeId,
        peer, peerSource, isWill, username, deliveryStage, origin, receipt
    )

    // The clone functions return this instance when nothing changes, BrokerMessage is immutable
    // (messageUuid is only assigned at construction), so it can be shared between subscribers.

    fun cloneWithNewQoS(qosLevel: Int): BrokerMessage =
        if (qosLevel == this.qosLevel) this else copy(qosLevel = qosLevel)

    fun cloneWithNewMessageId(messageId: Int): BrokerMessage =
        if (messageId == this.messageId) this else copy(messageId = messageId)

    /**
     * Clone message with the QoS and retain flag for a subscriber in one copy.
     */
    fun cloneForSubscriber(qosLevel: Int, retainFlag: Boolean): BrokerMessage =
        if (qosLevel == this.qosLevel && retainFlag == this.isRetain) this
        else copy(qosLevel = qosLevel, isRetain = retainFlag)

    /**
     * Clone message with a different retain flag.
     * Used for MQTT v5 Retain As Published (RAP) subscription option.
     * 
     * @param retainFlag The new retain flag value
     * @return Cloned message with updated retain flag
     */
    fun cloneWithRetainFlag(retainFlag: Boolean): BrokerMessage =
        if (retainFlag == this.isRetain) this else copy(isRetain = retainFlag)

    fun cloneWithOriginNodeId(originNodeId: String?): BrokerMessage =
        if (originNodeId == this.originNodeId) this else copy(originNodeId = originNodeId)

    private fun getPayloadAsBuffer(): Buffer = Buffer.buffer(payload)

    fun getPayloadAsString(): String {
        return try {
            String(payload, Charsets.UTF_8)
        } catch (e: Exception) {
            getPayloadAsBase64()
        }
    }

    fun getPayloadAsJson(): String? {
        return try {
            val jsonString = String(payload, Charsets.UTF_8)
            Json.decodeValue(jsonString) // Check if it is a valid JSON
            jsonString
        } catch (e: Exception) {
            null
        }
    }

    // Payload as a JSON string only when it is a JSON object. CrateDB OBJECT
    // columns store any other JSON value (42, [1,2], "x") silently as {}.
    fun getPayloadAsJsonObject(): String? {
        return try {
            val jsonString = String(payload, Charsets.UTF_8)
            if (Json.decodeValue(jsonString) is io.vertx.core.json.JsonObject) jsonString else null
        } catch (e: Exception) {
            null
        }
    }

    fun getPayloadAsJsonValue(): Any? {
        return try {
            val jsonString = String(payload, Charsets.UTF_8)
            Json.decodeValue(jsonString)
        } catch (e: Exception) {
            null
        }
    }

    fun getPayloadAsJsonValueOrString(): Any {
        val str = try {
            String(payload, Charsets.UTF_8)
        } catch (e: Exception) {
            return getPayloadAsBase64()
        }
        return try {
            Json.decodeValue(str)
        } catch (e: Exception) {
            str
        }
    }

    fun getPayloadAsBase64(): String = Base64.getEncoder().encodeToString(payload)

    fun isExpired(): Boolean {
        val interval = messageExpiryInterval ?: return false
        if (interval <= 0) return false
        val ageSeconds = (System.currentTimeMillis() - time.toEpochMilli()) / 1000
        return ageSeconds >= interval
    }

    private fun getQoS(): MqttQoS = MqttQoS.valueOf(qosLevel)

    /**
     * Size in bytes of the PUBLISH packet this message is encoded to for a subscriber, used to
     * respect the client's Maximum Packet Size (MQTT 5.0 [MQTT-3.1.2-24]).
     */
    fun encodedPublishSize(mqtt5: Boolean, subscriptionIdentifiers: List<Int> = emptyList()): Long {
        fun varIntSize(value: Long): Int = when {
            value < 128 -> 1
            value < 16_384 -> 2
            value < 2_097_152 -> 3
            else -> 4
        }
        fun utf8(s: String): Int = 2 + s.toByteArray(Charsets.UTF_8).size

        var remaining = utf8(topicName).toLong() + (if (qosLevel > 0) 2 else 0) + payload.size
        if (mqtt5) {
            var props = 0L
            if (messageExpiryInterval != null) props += 5
            if (payloadFormatIndicator != null) props += 2
            contentType?.let { props += 1 + utf8(it) }
            responseTopic?.let { props += 1 + utf8(it) }
            correlationData?.let { props += 3 + it.size }
            userProperties?.forEach { (k, v) -> props += 1 + utf8(k) + utf8(v) }
            subscriptionIdentifiers.forEach { props += 1 + varIntSize(it.toLong()) }
            remaining += varIntSize(props) + props
        }
        return 1 + varIntSize(remaining) + remaining
    }

    fun publishToEndpoint(endpoint: MqttEndpoint, qos: MqttQoS=getQoS(), subscriptionIdentifiers: List<Int> = emptyList(), dup: Boolean = isDup): Future<Int> {
        if (isExpired()) {
            return Future.succeededFuture(0)
        }

        // For MQTT v5.0 clients, include properties
        if (endpoint.protocolVersion() == 5) {
            val properties = io.netty.handler.codec.mqtt.MqttProperties()
            
            // Add Message Expiry Interval if present
            // Per MQTT v5 spec: Update expiry interval to reflect time remaining
            messageExpiryInterval?.let { originalInterval ->
                val ageSeconds = (System.currentTimeMillis() - time.toEpochMilli()) / 1000
                val remainingSeconds = (originalInterval - ageSeconds).coerceAtLeast(0)
                if (remainingSeconds > 0) {
                    properties.add(io.netty.handler.codec.mqtt.MqttProperties.IntegerProperty(
                        2, // Property ID for Message Expiry Interval
                        remainingSeconds.toInt()
                    ))
                }
            }
            
            // Add Payload Format Indicator if present
            payloadFormatIndicator?.let {
                properties.add(io.netty.handler.codec.mqtt.MqttProperties.IntegerProperty(
                    1, // Property ID for Payload Format Indicator
                    it
                ))
            }
            
            // Add Content Type if present
            contentType?.let {
                properties.add(io.netty.handler.codec.mqtt.MqttProperties.StringProperty(
                    3, // Property ID for Content Type
                    it
                ))
            }
            
            // Add Response Topic if present
            responseTopic?.let {
                properties.add(io.netty.handler.codec.mqtt.MqttProperties.StringProperty(
                    8, // Property ID for Response Topic
                    it
                ))
            }
            
            // Add Correlation Data if present
            correlationData?.let {
                properties.add(io.netty.handler.codec.mqtt.MqttProperties.BinaryProperty(
                    9, // Property ID for Correlation Data
                    it
                ))
            }
            
            // Add User Properties if present (Property ID 38)
            userProperties?.forEach { (key, value) ->
                properties.add(io.netty.handler.codec.mqtt.MqttProperties.UserProperty(key, value))
            }

            // Add Subscription Identifiers of all matching subscriptions (Property ID 11, MQTT 5.0 §3.3.4)
            subscriptionIdentifiers.forEach {
                properties.add(io.netty.handler.codec.mqtt.MqttProperties.IntegerProperty(11, it))
            }

            return endpoint.publish(topicName, getPayloadAsBuffer(), qos, dup, isRetain, messageId, properties)
        } else {
            // MQTT v3.1.1 clients - no properties
            return endpoint.publish(topicName, getPayloadAsBuffer(), qos, dup, isRetain, messageId)
        }
    }
}

/** Tells the publisher of a message when it is stored for all persistent sessions that need it. */
class WriteReceipt {
    private val open = AtomicInteger(1) // The writes, and one until the message is routed
    private val promise = Promise.promise<Void>()
    val future: Future<Void> get() = promise.future()

    fun addWrite() { open.incrementAndGet() }

    /** A write has ended, or the routing. */
    fun done() { if (open.decrementAndGet() == 0) promise.tryComplete() }

    /** The message does not get into all queues. */
    fun fail(cause: Throwable) { promise.tryFail(cause) }
}
