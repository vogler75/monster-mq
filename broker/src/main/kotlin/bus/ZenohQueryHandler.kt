package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import at.rocworks.stores.IMessageStore
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.zenoh.bytes.Encoding
import io.zenoh.bytes.ZBytes
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.query.Query
import io.zenoh.query.ReplyOptions
import java.util.Base64
import java.util.logging.Logger

/**
 * Answers Zenoh queries with the current values of the message stores.
 *
 * @param allowFilters the Allow filters limited to [localPrefix]
 * @param isAllowed applies Allow and Deny to a topic
 * @param stores the stores to read; the first one with a value for a topic wins
 */
internal class ZenohQueryHandler(
    private val brokerId: String,
    private val localPrefix: String,
    private val remotePrefix: String,
    private val allowFilters: List<String>,
    private val isAllowed: (String) -> Boolean,
    private val stores: () -> List<IMessageStore>,
    private val logger: Logger
) {
    private val queryWarning = RateLimitedWarning(logger)

    /** Without a reply or a close, the caller waits for its whole timeout. */
    fun handle(query: Query) = query.use {
        val key = query.keyExpr.toString()
        try {
            val messages = findMessages(key)
            if (messages.isNotEmpty()) {
                // The format depends only on the query, so that callers know it in advance
                if (key.contains('*')) replyDocument(query, key, messages) else replyMessage(query, messages.single())
            }
        } catch (error: Exception) {
            queryWarning.warn { "Failed to answer the Zenoh query [$key]: ${error.message}" }
        }
    }

    private fun findMessages(queryKey: String): List<BrokerMessage> {
        val matches = topicMatcher(queryKey)
        val found = LinkedHashMap<String, BrokerMessage>()
        val filters = ZenohTopicMapper.storeFilters(queryKey, localPrefix, remotePrefix)
            .flatMap { filter -> allowFilters.mapNotNull { ZenohTopicMapper.intersect(filter, it) } }
            .let(ZenohTopicMapper::minimalFilters)
        for (store in stores()) for (filter in filters) {
            store.findMatchingMessages(filter) { message ->
                val topic = message.topicName
                if (topic !in found && !message.isExpired() && isAllowed(topic) && matches(topic)) found[topic] = message
                true
            }
        }
        return found.values.toList()
    }

    private fun topicMatcher(queryKey: String): (String) -> Boolean {
        if (!queryKey.contains('*')) {
            // Not compared as keys, because a native application may send a key that the bridge would encode
            val queriedTopic = ZenohTopicMapper.mapToMqttTopic(queryKey, localPrefix, remotePrefix)
            return { it == queriedTopic }
        }
        val query = KeyExpr.tryFrom(queryKey)
        return { topic ->
            val key = ZenohTopicMapper.mapToZenohKey(topic, localPrefix, remotePrefix)
            key != null && query.intersects(KeyExpr.tryFrom(key))
        }
    }

    private fun replyMessage(query: Query, message: BrokerMessage) {
        val options = ReplyOptions().apply {
            encoding = Encoding.APPLICATION_OCTET_STREAM
            attachment = ZBytes.from(ZenohMessageEnvelope.encode(brokerId, message))
        }
        query.reply(query.keyExpr, ZBytes.from(message.payload), options)
    }

    /** All messages in one document, because zenoh-java accepts only one reply per query. */
    private fun replyDocument(query: Query, queryKey: String, messages: List<BrokerMessage>) {
        val replyKey = KeyExpr.tryFrom(ZenohTopicMapper.replyKey(queryKey, brokerId))
        // zenoh-java 1.9.0 frees the query twice after a rejected reply, which can crash the process
        check(replyKey.intersects(KeyExpr.tryFrom(queryKey))) { "The reply key [$replyKey] does not match" }
        val document = JsonObject()
            .put("brokerId", brokerId)
            .put("messages", JsonArray(messages.map(::toJson)))
        query.reply(replyKey, ZBytes.from(document.encode()), ReplyOptions().apply { encoding = Encoding.APPLICATION_JSON })
    }

    private fun toJson(message: BrokerMessage): JsonObject {
        val text = String(message.payload, Charsets.UTF_8)
        val isText = text.toByteArray(Charsets.UTF_8).contentEquals(message.payload)
        return JsonObject()
            .put("topic", message.topicName)
            .put("key", ZenohTopicMapper.mapToZenohKey(message.topicName, localPrefix, remotePrefix))
            .put("payload", if (isText) text else Base64.getEncoder().encodeToString(message.payload))
            .put("payloadEncoding", if (isText) "text" else "base64")
            .put("qos", message.qosLevel)
            .put("clientId", message.clientId)
            .put("messageUuid", message.messageUuid)
            .put("timestamp", message.time.toEpochMilli())
    }
}
