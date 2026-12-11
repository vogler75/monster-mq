package at.rocworks.agents

import at.rocworks.Monster
import at.rocworks.Utils
import at.rocworks.stores.IMessageArchiveExtended
import dev.langchain4j.agent.tool.P
import dev.langchain4j.agent.tool.Tool
import dev.langchain4j.data.document.Metadata
import dev.langchain4j.data.segment.TextSegment
import dev.langchain4j.model.embedding.EmbeddingModel
import dev.langchain4j.store.embedding.EmbeddingSearchRequest
import dev.langchain4j.store.embedding.inmemory.InMemoryEmbeddingStore
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import java.util.logging.Logger

/**
 * Semantic index over an archive group, used for retrieval-augmented generation (RAG).
 *
 * Indexed documents:
 *  - the current value of every topic in the last-value store that matches one of the configured topic filters
 *  - the archived history of these topics within the lookback window, in chunks of [HISTORY_CHUNK_ROWS] rows (CSV)
 *
 * Refreshes are incremental: every document has a stable key and cached content, only new or changed
 * documents are embedded, and documents that disappeared are removed. The vector store is in-memory
 * and rebuilt after a broker restart.
 */
class AgentRagIndex(
    private val agentName: String,
    private val embeddingModel: EmbeddingModel,
    private val config: AgentConfig
) {
    private val logger: Logger = Utils.getLogger(AgentRagIndex::class.java)
    private val store = InMemoryEmbeddingStore<TextSegment>()
    // document key -> (content, embedding id)
    private val indexed = HashMap<String, Pair<String, String>>()
    private val refreshing = AtomicBoolean(false)

    data class Hit(val score: Double, val text: String, val topic: String?, val kind: String?)

    companion object {
        const val HISTORY_CHUNK_ROWS = 20
        const val MAX_HISTORY_ROWS_PER_TOPIC = 1000
        const val MAX_DOCUMENTS = 2000
        private const val EMBED_BATCH = 64
        private const val HISTORY_BUCKET_MILLIS = 5 * 60 * 1000L
        // LangChain4j relevance score (0..1), not raw cosine similarity.
        private const val MIN_SEARCH_SCORE = 0.6
    }

    fun size(): Int = synchronized(indexed) { indexed.size }

    /** Collects the documents to index. Blocking, runs on a worker thread. */
    internal fun collectDocuments(): LinkedHashMap<String, TextSegment> {
        val docs = LinkedHashMap<String, TextSegment>()
        val group = Monster.getArchiveHandler()?.getDeployedArchiveGroups()?.get(config.ragArchiveGroup) ?: run {
            logger.warning("Agent $agentName RAG: archive group '${config.ragArchiveGroup}' not found")
            return docs
        }
        val filters = config.ragTopics.ifEmpty { listOf("#") }

        // Current values
        val topics = LinkedHashSet<String>()
        val lastValStore = group.lastValStore
        if (lastValStore != null) {
            for (filter in filters) {
                lastValStore.findMatchingMessages(filter) { msg ->
                    if (topics.add(msg.topicName)) {
                        val text = "Topic ${msg.topicName} current value: ${msg.getPayloadAsString()} (at ${msg.time})"
                        docs["lastval:${msg.topicName}"] = segment(text, msg.topicName, "current")
                    }
                    docs.size < MAX_DOCUMENTS
                }
            }
        }

        // History chunks
        val archive = group.archiveStore as? IMessageArchiveExtended
        if (archive != null && config.ragLookbackSeconds > 0) {
            val end = Instant.now()
            val start = end.minusSeconds(config.ragLookbackSeconds)
            for (topic in topics) {
                if (docs.size >= MAX_DOCUMENTS) break
                val rows = try {
                    archive.getHistory(topic, start, end, MAX_HISTORY_ROWS_PER_TOPIC)
                } catch (e: Exception) {
                    logger.fine { "Agent $agentName RAG: history for $topic failed: ${e.message}" }
                    continue
                }
                for ((key, document) in historyDocuments(topic, rows)) {
                    if (docs.size >= MAX_DOCUMENTS) break
                    docs[key] = document
                }
            }
        }
        return docs
    }

    private fun segment(text: String, topic: String, kind: String) =
        TextSegment.from(text, Metadata().put("topic", topic).put("kind", kind))

    /** Boundaries depend on event time, not on the position of a row in a sliding query. */
    internal fun historyDocuments(topic: String, rows: JsonArray): Map<String, TextSegment> {
        val buckets = (0 until rows.size()).mapNotNull { i ->
            val row = rows.getJsonObject(i) ?: return@mapNotNull null
            val millis = timestampMillis(row) ?: return@mapNotNull null
            millis to row
        }.groupBy { (millis, _) -> Math.floorDiv(millis, HISTORY_BUCKET_MILLIS) }
        val documents = LinkedHashMap<String, TextSegment>()
        for (bucket in buckets.keys.sortedDescending()) {
            // Oldest first within a bucket so appends don't shift its completed 20-row chunks.
            val sortedRows = buckets.getValue(bucket).sortedWith(compareBy({ it.first }, { it.second.encode() }))
            sortedRows.chunked(HISTORY_CHUNK_ROWS).forEachIndexed { i, chunk ->
                val keys = chunk.flatMap { it.second.fieldNames() }.distinct().sorted()
                val header = keys.joinToString(",", transform = ::csvCell)
                val csv = chunk.joinToString("\n") { (_, row) -> keys.joinToString(",") { csvCell(row.getValue(it)) } }
                documents["history:$topic:$bucket:$i"] = segment("History of topic $topic:\n$header\n$csv", topic, "history")
            }
        }
        return documents
    }

    private fun timestampMillis(row: JsonObject): Long? = when (val value = row.getValue("timestamp")) {
        is Number -> value.toLong()
        is String -> runCatching { Instant.parse(value).toEpochMilli() }.getOrNull()
        else -> null
    }

    /** Synchronizes the vector store with the archive. Blocking; concurrent calls are skipped. */
    fun refresh() = refresh(::collectDocuments)

    internal fun refresh(collect: () -> Map<String, TextSegment>) {
        if (!refreshing.compareAndSet(false, true)) return
        try {
            val docs = collect()
            val toEmbed = ArrayList<Pair<String, TextSegment>>()
            val stale = ArrayList<String>()
            synchronized(indexed) {
                for ((key, segment) in docs) {
                    val existing = indexed[key]
                    if (existing == null || existing.first != segment.text()) toEmbed.add(key to segment)
                }
                indexed.keys.filter { it !in docs }.forEach { key -> indexed.remove(key)?.let { stale.add(it.second) } }
            }
            if (stale.isNotEmpty()) store.removeAll(stale)

            for (batch in toEmbed.chunked(EMBED_BATCH)) {
                val embeddings = embeddingModel.embedAll(batch.map { it.second }).content()
                batch.forEachIndexed { i, (key, segment) ->
                    val id = Utils.getUuid()
                    store.add(id, embeddings[i], segment)
                    val replaced = synchronized(indexed) { indexed.put(key, segment.text() to id) }
                    if (replaced != null) store.remove(replaced.second)
                }
            }
            if (toEmbed.isNotEmpty() || stale.isNotEmpty()) {
                logger.fine { "Agent $agentName RAG index: ${toEmbed.size} embedded, ${stale.size} removed, ${size()} total" }
            }
        } finally {
            refreshing.set(false)
        }
    }

    fun search(query: String, maxResults: Int): List<Hit> {
        if (size() == 0) return emptyList()
        val queryEmbedding = embeddingModel.embed(query).content()
        val request = EmbeddingSearchRequest.builder()
            .queryEmbedding(queryEmbedding)
            .maxResults(maxResults.coerceIn(1, 50))
            .minScore(MIN_SEARCH_SCORE)
            .build()
        return store.search(request).matches().mapNotNull { match ->
            val segment = match.embedded() ?: return@mapNotNull null
            Hit(match.score(), segment.text(), segment.metadata().getString("topic"), segment.metadata().getString("kind"))
        }
    }
}

/** LLM tool exposing the RAG index of an agent. */
class AgentRagTools(
    private val index: AgentRagIndex,
    private val defaultMaxResults: Int,
    private val toolLogger: (String, String, String) -> Unit
) {
    @Tool("Semantic search over the archived MQTT topic values and history of this agent's archive group. " +
        "Use it to find topics, values or past events by meaning when you do not know the exact topic name.")
    fun semanticSearch(
        @P("Natural language description of what to look for") query: String,
        @P("Maximum number of results (optional, default from agent config)", required = false) maxResults: Int?
    ): String {
        val result = try {
            val hits = index.search(query, maxResults?.takeIf { it > 0 } ?: defaultMaxResults)
            if (hits.isEmpty()) "No matching data found above the relevance threshold (the index may still be building)."
            else hits.joinToString("\n\n") { hit -> "[score=${"%.3f".format(hit.score)}]\n${hit.text}" }
        } catch (e: Exception) {
            "Error: semantic search failed: ${e.message}"
        }
        toolLogger("semanticSearch", "query=$query, maxResults=$maxResults", result)
        return result
    }
}
