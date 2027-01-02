package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import at.rocworks.stores.IMessageStore
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.zenoh.bytes.Encoding
import io.zenoh.bytes.ZBytes
import io.zenoh.exceptions.ZError
import io.zenoh.keyexpr.KeyExpr
import io.zenoh.query.Query
import io.zenoh.query.ReplyErrOptions
import io.zenoh.query.ReplyOptions
import java.util.Base64
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Logger

/**
 * Answers Zenoh queries with the current values of the message stores. The stores are read on worker threads, because
 * Zenoh delivers no samples while a callback is running.
 *
 * @param allowFilters the Allow filters limited to [localPrefix]
 * @param isAllowed applies Allow and Deny to a topic
 * @param stores the stores to read; the first one with a value for a topic wins
 */
internal class ZenohQueryHandler(
    private val brokerId: String,
    private val instanceId: String,
    private val localPrefix: String,
    private val remotePrefix: String,
    private val allowFilters: List<String>,
    private val isAllowed: (String) -> Boolean,
    private val stores: () -> List<IMessageStore>,
    private val limits: Limits,
    private val logger: Logger
) {
    class Limits(config: JsonObject) {
        val maxConcurrent: Int = config.getInteger("MaxConcurrent", 4)
        val maxQueued: Int = config.getInteger("MaxQueued", 100)
        val maxResults: Int = config.getInteger("MaxResults", 10_000)

        init {
            require(maxConcurrent > 0) { "Zenoh.Queries.MaxConcurrent must be greater than zero" }
            require(maxQueued > 0) { "Zenoh.Queries.MaxQueued must be greater than zero" }
            require(maxResults > 0) { "Zenoh.Queries.MaxResults must be greater than zero" }
        }
    }

    /**
     * A query that is answered exactly once, by a worker or by [close]. Without an answer the caller waits for its
     * whole timeout. The lock is needed because a second use of a [Query] would access freed native memory.
     */
    private class PendingQuery(private val query: Query) {
        val key: String = query.keyExpr.toString()

        @Volatile
        var isOpen = true
            private set

        @Synchronized
        fun finish(answer: (Query) -> Unit) {
            if (!isOpen) return
            isOpen = false
            answer(query)
        }
    }

    private class Result(val messages: List<BrokerMessage>, val truncated: Boolean)

    private val queryWarning = RateLimitedWarning(logger)
    private val overloadWarning = RateLimitedWarning(logger)
    private val pending = ConcurrentHashMap.newKeySet<PendingQuery>()
    private val threadNumber = AtomicInteger()
    private val workers = ThreadPoolExecutor(
        limits.maxConcurrent, limits.maxConcurrent, 30, TimeUnit.SECONDS, ArrayBlockingQueue(limits.maxQueued)
    ) { task -> Thread(task, "zenoh-query-${threadNumber.incrementAndGet()}").apply { isDaemon = true } }
        .apply { allowCoreThreadTimeOut(true) }

    /**
     * Does not block. Nothing may be thrown here: after an exception in a callback, zenoh-java frees the query twice,
     * which can crash the process.
     *
     * @param isResponsible whether this call answers a query with that key, as Zenoh can deliver a query several times
     */
    fun handle(zenohQuery: Query, isResponsible: (KeyExpr) -> Boolean) {
        val query = PendingQuery(zenohQuery)
        pending.add(query)
        try {
            // Keys with NUL or with characters above U+FFFF arrive, but zenoh-java cannot use them
            val key = try { KeyExpr.tryFrom(query.key) } catch (_: ZError) { null }
            when {
                key == null || !ZenohTopicMapper.isShortEnough(query.key) -> fail(query, "The key is too long or contains unsupported characters")
                ZenohTopicMapper.isTooComplex(query.key) -> fail(query, "The query has too many wildcards")
                isResponsible(key) -> workers.execute { answer(query) }
                else -> query.finish { it.close() }.also { pending.remove(query) }
            }
        } catch (_: RejectedExecutionException) {
            if (workers.isShutdown) fail(query, SHUTDOWN) else {
                overloadWarning.warn { "Rejected the Zenoh query [${query.key}]: ${limits.maxQueued} queries are already waiting" }
                fail(query, "Too many queries")
            }
        } catch (error: Throwable) {
            queryWarning.warn { "Failed to accept the Zenoh query [${query.key}]: $error" }
            fail(query, "The query failed")
        }
    }

    /** Ends all open queries with an error. A worker that still reads a store drops its result. */
    fun close() {
        workers.shutdown()
        workers.queue.clear()
        pending.toList().forEach { fail(it, SHUTDOWN) }
    }

    private fun answer(query: PendingQuery) {
        try {
            val result = findMessages(query)
            when {
                result.messages.isEmpty() -> query.finish { it.close() }
                // The format depends only on the query, so that callers know it in advance
                query.key.contains('*') -> replyDocument(query, result)
                else -> replyMessage(query, result.messages.single())
            }
        } catch (error: Throwable) {
            // Also for errors such as a lack of memory for the document, so that the caller does not wait
            queryWarning.warn { "Failed to answer the Zenoh query [${query.key}]: $error" }
            fail(query, "The query failed")
        } finally {
            pending.remove(query)
        }
    }

    private fun fail(query: PendingQuery, reason: String) {
        val message = JsonObject().put("brokerId", brokerId).put("error", reason).encode()
        try {
            query.finish { it.replyErr(ZBytes.from(message), ReplyErrOptions().apply { encoding = Encoding.APPLICATION_JSON }) }
        } catch (error: Exception) {
            queryWarning.warn { "Failed to send an error for the Zenoh query [${query.key}]: ${error.message}" }
        } finally {
            pending.remove(query)
        }
    }

    private fun findMessages(query: PendingQuery): Result {
        val matches = topicMatcher(query.key)
        val found = LinkedHashMap<String, BrokerMessage>()
        var truncated = false
        val filters = ZenohTopicMapper.storeFilters(query.key, localPrefix, remotePrefix)
            .flatMap { filter -> allowFilters.mapNotNull { ZenohTopicMapper.intersect(filter, it) } }
            .let(ZenohTopicMapper::minimalFilters)
        for (store in stores()) for (filter in filters) {
            if (truncated || !query.isOpen) break
            store.findMatchingMessages(filter) { message ->
                val topic = message.topicName
                // Some stores go on after false, so the limit is checked for every message
                if (!truncated && topic !in found && !message.isExpired() && isAllowed(topic) && matches(topic)) {
                    if (found.size < limits.maxResults) found[topic] = message else truncated = true
                }
                !truncated && query.isOpen
            }
        }
        return Result(found.values.toList(), truncated)
    }

    private fun topicMatcher(queryKey: String): (String) -> Boolean {
        if (!queryKey.contains('*')) {
            // Not compared as keys, because a native application may send a key that the bridge would encode
            val queriedTopic = ZenohTopicMapper.mapToMqttTopic(queryKey, localPrefix, remotePrefix)
            return { it == queriedTopic }
        }
        val query = ZenohKeyPattern(queryKey)
        return { topic -> ZenohTopicMapper.mapToZenohKey(topic, localPrefix, remotePrefix)?.let(query::matches) ?: false }
    }

    private fun replyMessage(query: PendingQuery, message: BrokerMessage) {
        val options = ReplyOptions().apply {
            encoding = Encoding.APPLICATION_OCTET_STREAM
            attachment = ZBytes.from(ZenohMessageEnvelope.encode(brokerId, instanceId, message))
        }
        query.finish { it.reply(it.keyExpr, ZBytes.from(message.payload), options) }
    }

    /** All messages in one document, because zenoh-java accepts only one reply per query. */
    private fun replyDocument(query: PendingQuery, result: Result) {
        val key = ZenohTopicMapper.replyKey(query.key, brokerId)
        // zenoh-java 1.9.0 frees the query twice after a rejected reply, which can crash the process
        check(ZenohKeyPattern(query.key).matches(key) && ZenohTopicMapper.isShortEnough(key)) { "The reply key [$key] is not valid" }
        val replyKey = KeyExpr.tryFrom(key)
        val document = JsonObject()
            .put("brokerId", brokerId)
            .put("truncated", result.truncated)
            .put("messages", JsonArray(result.messages.map(::toJson)))
        val payload = ZBytes.from(document.encode())
        query.finish { it.reply(replyKey, payload, ReplyOptions().apply { encoding = Encoding.APPLICATION_JSON }) }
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

    private companion object {
        const val SHUTDOWN = "The broker is shutting down"
    }
}
