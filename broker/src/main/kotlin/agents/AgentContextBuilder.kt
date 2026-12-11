package at.rocworks.agents

import at.rocworks.Utils
import at.rocworks.handlers.ArchiveGroup
import at.rocworks.stores.IMessageArchiveExtended
import at.rocworks.stores.IMessageStore
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.Locale

/** Collect and format a single invocation's MQTT/archive snapshot. Runs on the agent worker. */
internal class AgentContextBuilder(
    private val agentConfig: AgentConfig,
    private val archiveGroups: () -> Map<String, ArchiveGroup>,
    private val retainedStore: () -> IMessageStore?,
    private val logSummary: (List<String>) -> Unit = {}
) {
    private val logger = Utils.getLogger(AgentContextBuilder::class.java)

    private fun buildTriggerContextBlock(triggerContext: TriggerContext?): String {
        val triggerLines = mutableListOf<String>()
        if (triggerContext != null) {
            triggerLines.add("Triggered by: ${triggerContext.type}")
            if (triggerContext.topicName != null) {
                triggerLines.add("Triggering Topic: ${triggerContext.topicName}")
            }
            if (triggerContext.value != null) {
                triggerLines.add("Triggering Value: ${triggerContext.value}")
            }
        } else {
            triggerLines.add("Triggered by: MANUAL")
        }

        return if (triggerLines.isNotEmpty()) {
            "--- Trigger Context ---\n" + triggerLines.joinToString("\n") + "\n--- End Trigger Context ---\n\n"
        } else {
            ""
        }
    }

    fun buildContextData(triggerContext: TriggerContext? = null): String {
        val triggerBlock = buildTriggerContextBlock(triggerContext)
        val sections = mutableListOf<ContextBudget.Section>()
        val contextLogLines = mutableListOf<String>()  // Summary for conversation log
        // Without a token budget a line limit protects the LLM from huge contexts;
        // with a budget more data may be fetched because it is truncated afterwards.
        val maxLines = if (agentConfig.contextMaxTokens > 0) 5000 else 500
        var lineCount = 0

        // Fetch from archive last-value stores
        if (agentConfig.contextLastvalTopics.isNotEmpty()) {
            val archiveGroups = archiveGroups()
            for ((groupName, topicFilters) in agentConfig.contextLastvalTopics) {
                val store = archiveGroups[groupName]?.lastValStore ?: continue
                for (filter in topicFilters) {
                    val lines = mutableListOf<String>()
                    store.findMatchingMessages(filter) { msg ->
                        val value = msg.getPayloadAsString()
                        lines.add("[Archive:$groupName] ${msg.topicName} = $value (${toLocalTime(msg.time)})")
                        lineCount++ < maxLines // safety limit
                    }
                    if (lines.isNotEmpty()) {
                        sections.add(ContextBudget.Section(null, lines))
                        contextLogLines.add("  LastValue archive=$groupName filter=$filter -> ${lines.size} values")
                    }
                }
            }
        }

        // Fetch retained messages
        if (agentConfig.contextRetainedTopics.isNotEmpty()) {
            val retainedStore = retainedStore()
            if (retainedStore != null) {
                for (filter in agentConfig.contextRetainedTopics) {
                    val lines = mutableListOf<String>()
                    retainedStore.findMatchingMessages(filter) { msg ->
                        val value = msg.getPayloadAsString()
                        lines.add("[Retained] ${msg.topicName} = $value")
                        lineCount++ < maxLines
                    }
                    if (lines.isNotEmpty()) {
                        sections.add(ContextBudget.Section(null, lines))
                        contextLogLines.add("  Retained filter=$filter -> ${lines.size} values")
                    }
                }
            }
        }

        // Fetch history data
        if (agentConfig.contextHistoryQueries.isNotEmpty()) {
            val archiveGroups = archiveGroups()
            for (query in agentConfig.contextHistoryQueries) {
                if (query.topics.isEmpty()) continue
                val archiveGroup = archiveGroups[query.archiveGroup] ?: continue
                val archiveStore = archiveGroup.archiveStore
                if (archiveStore !is IMessageArchiveExtended) continue

                val endTime = Instant.now()
                val startTime = endTime.minusSeconds(query.lastSeconds.toLong())

                if (query.isRaw()) {
                    // Raw history: pass result directly to the LLM
                    for (topic in query.topics) {
                        try {
                            val history = archiveStore.getHistory(topic, startTime, endTime, 500)
                            if (history.size() > 0) {
                                val title = "[History:${query.archiveGroup}:RAW] $topic (last ${query.lastSeconds}s, ${history.size()} records):"
                                contextLogLines.add("  History archive=${query.archiveGroup} mode=RAW topic=$topic range=${startTime}..${endTime} -> ${history.size()} rows")
                                val csv = jsonArrayToCsvRows(history, query.decimals)
                                sections.add(ContextBudget.Section(title, csv, headLines = 1, keepTail = true))
                                lineCount += csv.size
                            }
                        } catch (e: Exception) {
                            logger.warning("Failed to fetch raw history for $topic in ${query.archiveGroup}: ${e.message}")
                        }
                    }
                } else {
                    // Aggregated history
                    try {
                        val result = archiveStore.getAggregatedHistory(
                            topics = query.topics,
                            startTime = startTime,
                            endTime = endTime,
                            intervalMinutes = query.intervalMinutes(),
                            functions = listOf(query.function.uppercase()),
                            fields = query.fields
                        )
                        val rows = result.getJsonArray("rows")
                        val rowCount = rows?.size() ?: 0
                        if (rowCount > 0) {
                            val title = "[History:${query.archiveGroup}:${query.interval}:${query.function}] ${query.topics.joinToString(", ")} (last ${query.lastSeconds}s, $rowCount rows):"
                            contextLogLines.add("  History archive=${query.archiveGroup} mode=${query.interval}:${query.function} topics=${query.topics.joinToString(",")} range=${startTime}..${endTime} -> $rowCount rows")
                            val csv = columnarJsonToCsvRows(result, query.decimals)
                            sections.add(ContextBudget.Section(title, csv, headLines = 1, keepTail = true))
                            lineCount += csv.size
                        }
                    } catch (e: Exception) {
                        logger.warning("Failed to fetch aggregated history for ${query.topics} in ${query.archiveGroup}: ${e.message}")
                    }
                }
                if (lineCount >= maxLines) break
            }
        }

        val now = Instant.now().atZone(localZone)
        val header = "--- Context Data (current time: ${now.format(localTimeFormatter)}, timezone: $localZone) ---"
        val footer = "--- End Context Data ---"

        // Apply the token budget; the trigger block, header and footer are never truncated
        val fitted = if (agentConfig.contextMaxTokens > 0) {
            val reserved = ContextBudget.estimateTokens(triggerBlock) + ContextBudget.estimateTokens(header) +
                ContextBudget.estimateTokens(footer) + 2
            val before = sections.sumOf { ContextBudget.sectionTokens(it) }
            val result = ContextBudget.fit(sections, maxOf(0, agentConfig.contextMaxTokens - reserved))
            val after = result.sumOf { ContextBudget.sectionTokens(it) }
            if (after < before) contextLogLines.add("  Budget: ~$before tokens truncated to ~$after (contextMaxTokens=${agentConfig.contextMaxTokens})")
            result
        } else sections
        val lines = ContextBudget.render(fitted)

        logSummary(contextLogLines)

        if (lines.isEmpty()) return triggerBlock.trimEnd()

        val mainContext = "$header\n" +
            lines.joinToString("\n") +
            "\n$footer"

        return if (triggerBlock.isNotBlank()) {
            triggerBlock + mainContext
        } else {
            mainContext
        }
    }

    /**
     * Builds an immutable structured context snapshot as a JsonObject.
     * Used by Jev and structured decision models as the 'state' input.
     */
    fun buildContextSnapshot(triggerContext: TriggerContext? = null, input: String? = null): JsonObject {
        val state = JsonObject()

        // 1. Trigger context
        val triggerObj = JsonObject()
        if (triggerContext?.topicName != null) {
            triggerObj.put("topic", triggerContext.topicName)
            val raw = triggerContext.value ?: input
            if (raw != null) {
                triggerObj.put("payload", parseJsonOrString(raw))
            }
        } else if (input != null) {
            triggerObj.put("payload", parseJsonOrString(input))
        }
        if (!triggerObj.isEmpty) {
            state.put("trigger", triggerObj)
        }

        // 2. Current context (LastVal)
        if (agentConfig.contextLastvalTopics.isNotEmpty()) {
            val currentObj = JsonObject()
            val archiveGroups = archiveGroups()
            for ((groupName, topicFilters) in agentConfig.contextLastvalTopics) {
                val store = archiveGroups[groupName]?.lastValStore ?: continue
                for (filter in topicFilters) {
                    store.findMatchingMessages(filter) { msg ->
                        currentObj.put(msg.topicName, parseJsonOrString(msg.getPayloadAsString()))
                        currentObj.size() < 500
                    }
                }
            }
            state.put("current", currentObj)
        }

        // 3. Retained messages
        if (agentConfig.contextRetainedTopics.isNotEmpty()) {
            val retainedObj = JsonObject()
            val retainedStore = retainedStore()
            if (retainedStore != null) {
                for (filter in agentConfig.contextRetainedTopics) {
                    retainedStore.findMatchingMessages(filter) { msg ->
                        retainedObj.put(msg.topicName, parseJsonOrString(msg.getPayloadAsString()))
                        retainedObj.size() < 500
                    }
                }
            }
            state.put("retained", retainedObj)
        }

        // 4. Historical context
        if (agentConfig.contextHistoryQueries.isNotEmpty()) {
            val historyObj = JsonObject()
            val archiveGroups = archiveGroups()
            for (query in agentConfig.contextHistoryQueries) {
                if (query.topics.isEmpty()) continue
                val archiveGroup = archiveGroups[query.archiveGroup] ?: continue
                val archiveStore = archiveGroup.archiveStore
                if (archiveStore !is IMessageArchiveExtended) continue

                val endTime = Instant.now()
                val startTime = endTime.minusSeconds(query.lastSeconds.toLong())

                if (query.isRaw()) {
                    val rawObj = JsonObject()
                    for (topic in query.topics) {
                        try {
                            val history = archiveStore.getHistory(topic, startTime, endTime, 500)
                            rawObj.put(topic, history)
                        } catch (e: Exception) {
                            logger.warning("Failed to fetch raw history for $topic: ${e.message}")
                        }
                    }
                    historyObj.put("${query.archiveGroup}:RAW", rawObj)
                } else {
                    try {
                        val result = archiveStore.getAggregatedHistory(
                            topics = query.topics,
                            startTime = startTime,
                            endTime = endTime,
                            intervalMinutes = query.intervalMinutes(),
                            functions = listOf(query.function.uppercase()),
                            fields = query.fields
                        )
                        historyObj.put("${query.archiveGroup}:${query.interval}:${query.function}", result)
                    } catch (e: Exception) {
                        logger.warning("Failed to fetch aggregated history for ${query.topics}: ${e.message}")
                    }
                }
            }
            state.put("history", historyObj)
        }

        return state
    }

    private fun parseJsonOrString(raw: String): Any {
        val trimmed = raw.trim()
        if (trimmed.startsWith("{") && trimmed.endsWith("}")) {
            try { return JsonObject(trimmed) } catch (_: Exception) {}
        } else if (trimmed.startsWith("[") && trimmed.endsWith("]")) {
            try { return JsonArray(trimmed) } catch (_: Exception) {}
        }
        return trimmed.toDoubleOrNull() ?: trimmed.toLongOrNull() ?: trimmed.toBooleanStrictOrNull() ?: raw
    }

    private val localZone: ZoneId by lazy {
        agentConfig.timezone?.let {
            try { ZoneId.of(it) } catch (_: Exception) { ZoneId.systemDefault() }
        } ?: ZoneId.systemDefault()
    }
    private val localTimeFormatter: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ssXXX")

    private fun toLocalTime(utcString: String): String {
        return try {
            val instant = Instant.parse(utcString)
            instant.atZone(localZone).format(localTimeFormatter)
        } catch (_: Exception) {
            utcString
        }
    }

    fun toLocalTime(instant: Instant): String {
        return instant.atZone(localZone).format(localTimeFormatter)
    }

    private fun formatValue(value: Any?, decimals: Int?): String {
        if (decimals != null && value is Number) {
            return "%.${decimals}f".format(Locale.ROOT, value.toDouble())
        }
        val text = csvText(value)
        return csvCell(if (text.length > 18 && text[10] == 'T' && text.endsWith("Z")) toLocalTime(text) else text)
    }

    /** Format each CSV record as one unit so the context budget cannot split a multiline field. */
    private fun columnarJsonToCsvRows(result: JsonObject, decimals: Int?): List<String> {
        val columns = result.getJsonArray("columns") ?: return emptyList()
        val rows = result.getJsonArray("rows") ?: return emptyList()
        return buildList {
            add(columns.joinToString(",", transform = ::csvCell))
            for (i in 0 until rows.size()) {
                val row = rows.getJsonArray(i) ?: continue
                add((0 until row.size()).joinToString(",") { formatValue(row.getValue(it), decimals) })
            }
        }
    }

    private fun jsonArrayToCsvRows(array: JsonArray, decimals: Int?): List<String> {
        if (array.isEmpty) return emptyList()
        val keys = array.getJsonObject(0)?.fieldNames()?.toList() ?: return emptyList()
        return buildList {
            add(keys.joinToString(",", transform = ::csvCell))
            for (i in 0 until array.size()) {
                val obj = array.getJsonObject(i) ?: continue
                add(keys.joinToString(",") { formatValue(obj.getValue(it), decimals) })
            }
        }
    }
}
