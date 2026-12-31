package at.rocworks.data

import at.rocworks.Utils
import java.util.concurrent.ConcurrentHashMap

/**
 * Fast hash-based index for exact topic subscriptions (no wildcards).
 *
 * O(1) lookup performance for exact topic matches.
 * This index ONLY stores subscriptions without wildcards (+, #).
 *
 * Thread-safe via ConcurrentHashMap.
 */
class TopicIndexExact {
    private val logger = Utils.getLogger(this::class.java)

    // topic → Set<(ClientId, QoS)>
    private val index = ConcurrentHashMap<String, MutableSet<Pair<String, Int>>>()

    /**
     * Add an exact topic subscription.
     *
     * @param topic Exact topic name (no wildcards)
     * @param clientId Client identifier
     * @param qos Quality of Service level (0, 1, or 2)
     */
    fun add(topic: String, clientId: String, qos: Int) {
        require(!topic.contains('+') && !topic.contains('#')) {
            "ExactTopicIndex only accepts topics without wildcards, got: $topic"
        }

        logger.finest { "ExactTopicIndex.add: topic=[$topic] clientId=[$clientId] qos=[$qos]" }

        // Atomic with remove(), otherwise the client could be added to a set that is just being removed
        index.compute(topic) { _, subscribers ->
            (subscribers ?: ConcurrentHashMap.newKeySet()).also { it.add(Pair(clientId, qos)) }
        }
    }

    /**
     * Remove a subscription from exact index.
     *
     * @param topic Exact topic name
     * @param clientId Client identifier
     * @return true if subscription was removed, false if it didn't exist
     */
    fun remove(topic: String, clientId: String): Boolean {
        require(!topic.contains('+') && !topic.contains('#')) {
            "ExactTopicIndex only accepts topics without wildcards, got: $topic"
        }

        logger.finest { "ExactTopicIndex.remove: topic=[$topic] clientId=[$clientId]" }

        var removed = false
        index.computeIfPresent(topic) { _, subscribers ->
            removed = subscribers.removeAll { it.first == clientId }
            subscribers.takeIf { it.isNotEmpty() } // Clean up empty entries
        }
        return removed
    }

    /**
     * Find subscribers for an exact topic match.
     * O(1) operation.
     *
     * @param topic Exact topic name
     * @return List of (ClientId, QoS) pairs
     */
    fun findSubscribers(topic: String): List<Pair<String, Int>> {
        return index[topic]?.let { ArrayList(it) } ?: emptyList() // toList() can fail while a client is removed
    }

    /**
     * Get all topics that have subscribers (useful for cluster sync).
     *
     * @return Set of topic names with at least one subscriber
     */
    fun getAllTopics(): Set<String> {
        return HashSet(index.keys)
    }

    /**
     * Check if a topic has any subscribers.
     *
     * @param topic Topic name
     * @return true if topic has subscribers
     */
    fun hasSubscribers(topic: String): Boolean {
        return index.containsKey(topic) && index[topic]?.isNotEmpty() == true
    }

    /**
     * Check if a specific client has a subscription to a topic.
     *
     * @param topic Topic name
     * @param clientId Client identifier
     * @return true if client has this subscription
     */
    fun hasSubscriber(topic: String, clientId: String): Boolean {
        val subscribers = index[topic] ?: return false
        return subscribers.any { it.first == clientId }
    }

    /**
     * Get the count of unique topics with subscribers.
     */
    fun topicCount(): Int = index.size

    /** Calls cb for every (topic, clientId) subscription. */
    fun forEachSubscription(cb: (topic: String, clientId: String) -> Unit) {
        index.forEach { (topic, subs) -> subs.forEach { cb(topic, it.first) } }
    }

    /**
     * Get total number of subscriptions across all topics.
     */
    fun subscriptionCount(): Int = index.values.sumOf { it.size }

    /**
     * Clear all subscriptions for a client (useful for client disconnection).
     *
     * @param clientId Client identifier
     * @return List of topics that had this client's subscriptions
     */
    fun removeClient(clientId: String): List<String> {
        val affectedTopics = mutableListOf<String>()

        index.forEach { (topic, subscribers) ->
            if (subscribers.any { it.first == clientId } && remove(topic, clientId)) affectedTopics.add(topic)
        }

        return affectedTopics
    }

    /**
     * Dump index state for debugging.
     */
    override fun toString(): String {
        return buildString {
            append("ExactTopicIndex(topics=${index.size}, subscriptions=${subscriptionCount()})\n")
            index.forEach { (topic, subscribers) ->
                append("  $topic: ${subscribers.joinToString(", ") { (cid, qos) -> "$cid:$qos" }}\n")
            }
        }
    }
}
