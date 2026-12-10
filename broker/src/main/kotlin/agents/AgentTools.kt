package at.rocworks.agents

import at.rocworks.Const
import at.rocworks.Monster
import at.rocworks.MqttValidation
import at.rocworks.Utils
import at.rocworks.handlers.ArchiveGroup
import at.rocworks.handlers.ArchiveHandler
import at.rocworks.stores.IMessageArchiveExtended
import at.rocworks.stores.IMessageStore
import at.rocworks.data.BrokerMessage
import at.rocworks.data.TopicTree
import dev.langchain4j.agent.tool.P
import dev.langchain4j.agent.tool.Tool
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.time.Instant
import java.util.logging.Logger

/**
 * Broker tools exposed to AI agents via LangChain4j @Tool annotations.
 * Reuses the same underlying stores as the MCP server and flow engine.
 */
class AgentTools(
    private val archiveHandler: ArchiveHandler?,
    private val retainedStore: IMessageStore?,
    private val agentClientId: String,
    private val agentName: String,
    private val a2aOrg: String = "default",
    private val a2aSite: String = "default",
    private val defaultArchiveGroup: String = "Default",
    private val toolLogger: ((String, String, String) -> Unit)? = null,
    private val vertx: Vertx? = null,
    private val taskTimeoutSeconds: Long = 60,
    private val getCurrentTaskId: (() -> String?)? = null,
    private val registerPendingTask: ((taskId: String, targetAgent: String, input: String) -> Unit)? = null,
    private val subAgentsAllowAll: Boolean = false,
    private val subAgents: List<String> = emptyList(),
    private val visibleAgentTags: List<String> = emptyList(),
    private val isolatedAgent: Boolean = false,
    private val allowedPublishTopics: List<String> = emptyList(),
    // Blocks the calling (LLM worker) thread until the sub-agent reply arrives or the timeout elapses.
    // The executor must create the wait handle in registerPendingTask so a fast reply cannot be missed.
    private val awaitSubAgentResult: ((taskId: String, targetAgent: String, timeoutSec: Long) -> String)? = null,
    private val cancelPendingTask: ((taskId: String) -> Unit)? = null,
    private val getCurrentCallStack: (() -> List<String>)? = null,
    private val maxCallDepth: Int = DEFAULT_MAX_CALL_DEPTH,
    // Publishes a task to another agent; defaults to the broker session handler (overridable for tests)
    private val taskPublisher: ((topic: String, payload: String) -> Boolean)? = null,
    private val messagePublisher: (BrokerMessage) -> Boolean = { message ->
        Monster.getSessionHandler()?.let { it.publishMessage(message); true } ?: false
    }
) {
    companion object {
        const val DEFAULT_MAX_CALL_DEPTH = 5
        private val RESERVED_PUBLISH_NAMESPACES = listOf("a2a/v1", "\$SYS")
    }

    private val logger: Logger = Utils.getLogger(AgentTools::class.java)

    private val nativeToolNames: Set<String> by lazy {
        this::class.java.methods
            .filter { it.isAnnotationPresent(Tool::class.java) }
            .map { it.name }
            .toSet()
    }

    fun isNativeTool(name: String): Boolean = name in nativeToolNames

    private fun getArchiveGroups(): Map<String, ArchiveGroup> {
        return archiveHandler?.getDeployedArchiveGroups() ?: emptyMap()
    }

    private fun logTool(name: String, args: String, result: String): String {
        toolLogger?.invoke(name, args, result)
        return result
    }

    private fun canAccessAgent(name: String, tags: List<String>): Boolean {
        if (name == agentName) return false
        if (isolatedAgent) return false
        if (visibleAgentTags.isNotEmpty() && tags.intersect(visibleAgentTags.toSet()).isEmpty()) return false
        if (!subAgentsAllowAll && subAgents.isNotEmpty() && name !in subAgents) return false
        return true
    }

    @Tool("Publish a message to an MQTT topic. Use this to send data or commands to other systems.")
    fun publishMessage(
        @P("The MQTT topic to publish to") topic: String,
        @P("The message payload (text or JSON)") payload: String
    ): String {
        val args = "topic=$topic"
        if (!isValidTopicName(topic)) {
            return logTool("publishMessage", args, "Publish rejected: invalid MQTT topic name.")
        }
        val reserved = RESERVED_PUBLISH_NAMESPACES.firstOrNull { isInsideNamespace(topic, it) }
        // A broad filter such as '#' is not an explicit grant to publish internal protocol traffic.
        val matchingFilters = if (reserved == null) allowedPublishTopics else allowedPublishTopics.filter { filter ->
            isInsideNamespace(filter, reserved) && MqttValidation.isValidTopicFilter(filter)
        }
        if ((reserved != null || allowedPublishTopics.isNotEmpty()) && !TopicTree.anyMatch(matchingFilters, topic)) {
            val reason = if (reserved != null) "reserved namespace '$reserved' needs an explicit allowlist entry"
                else "does not match any allowed publish topics"
            return logTool("publishMessage", args, "Publish rejected: topic '$topic' $reason.")
        }
        val result = try {
            if (messagePublisher(BrokerMessage(agentClientId, topic, payload))) "Published to $topic"
            else "Error publishing: broker session handler unavailable."
        } catch (e: Exception) {
            logger.warning("publishMessage error: ${e.message}")
            "Error publishing: ${e.message}"
        }
        return logTool("publishMessage", args, result)
    }

    private fun isInsideNamespace(value: String, namespace: String): Boolean =
        value == namespace || value.startsWith("$namespace/")

    private fun isValidTopicName(topic: String): Boolean =
        MqttValidation.isValidTopicName(topic) && Charsets.UTF_8.newEncoder().canEncode(topic) &&
            topic.toByteArray(Charsets.UTF_8).size <= 65_535

    @Tool("List the running flow engine instances with their input and output topics. " +
        "To trigger a flow, publish a value to one of its input topics with publishMessage; " +
        "its results are published to its output topics.")
    fun listFlows(): String {
        val result = try {
            val engine = Monster.getFlowEngineExtension()
            val flows = engine?.getActiveFlows()?.mapNotNull { engine.getExecutor(it)?.describe() } ?: emptyList()
            if (flows.isEmpty()) "No flow instances are running on this broker node."
            else JsonArray(flows).encodePrettily()
        } catch (e: Exception) {
            "Error listing flows: ${e.message}"
        }
        return logTool("listFlows", "", result)
    }

    @Tool("Get the current/last known value for one or more MQTT topics from the last-value store.")
    fun getTopicValues(
        @P("Comma-separated list of exact MQTT topics") topics: String,
        @P("Archive group name, or null to use the agent's default") archiveGroup: String?
    ): String {
        val result = try {
            val group = if (archiveGroup.isNullOrBlank()) defaultArchiveGroup else archiveGroup
            val store = getArchiveGroups()[group]?.lastValStore
            if (store == null) return logTool("getTopicValues", "topics=$topics", "No LastValueStore for archive group '$group'")

            logger.info("getTopicValues: resolved last-value store type = ${store.getType()} (${store.javaClass.name}) for group '$group'. getting values for topics: $topics")

            val results = JsonArray()
            for (topic in topics.split(",").map { it.trim() }) {
                val msg = store[topic]
                if (msg != null) {
                    results.add(JsonObject()
                        .put("topic", msg.topicName)
                        .put("value", msg.getPayloadAsJsonValueOrString())
                        .put("timestamp", msg.time.toEpochMilli())
                    )
                }
            }
            results.encodePrettily()
        } catch (e: Exception) {
            logger.warning("getTopicValues error: ${e.message}")
            "Error: ${e.message}"
        }
        return logTool("getTopicValues", "topics=$topics", result)
    }

    @Tool("Search for MQTT topics matching a pattern. Use MQTT wildcards: + for single level, # for multi level.")
    fun findTopics(
        @P("MQTT topic pattern (e.g., 'sensors/#', 'plant/+/temperature')") pattern: String,
        @P("Archive group name, or null to use the agent's default") archiveGroup: String?
    ): String {
        val result = try {
            val group = if (archiveGroup.isNullOrBlank()) defaultArchiveGroup else archiveGroup
            val store = getArchiveGroups()[group]?.lastValStore
            if (store == null) return logTool("findTopics", "pattern=$pattern", "No LastValueStore for archive group '$group'")

            logger.info("findTopics: resolved last-value store type = ${store.getType()} (${store.javaClass.name}) for group '$group'. finding matching topics for pattern: $pattern")

            val results = JsonArray()
            var count = 0
            store.findMatchingTopics(pattern) { topic ->
                if (count < 100) {
                    results.add(topic)
                    count++
                    true
                } else false
            }
            results.encodePrettily()
        } catch (e: Exception) {
            logger.warning("findTopics error: ${e.message}")
            "Error: ${e.message}"
        }
        return logTool("findTopics", "pattern=$pattern", result)
    }

    @Tool("Query historical messages from the message archive for a specific topic within a time range.")
    fun queryHistory(
        @P("MQTT topic to query") topic: String,
        @P("Start time in ISO-8601 format (e.g., '2024-01-01T00:00:00Z'), or null for no lower bound") startTime: String?,
        @P("End time in ISO-8601 format, or null for now") endTime: String?,
        @P("Maximum number of messages to return (default: 100)") limit: Int?,
        @P("Archive group name, or null to use the agent's default") archiveGroup: String?
    ): String {
        val result = try {
            val group = if (archiveGroup.isNullOrBlank()) defaultArchiveGroup else archiveGroup
            val store = getArchiveGroups()[group]?.archiveStore as? IMessageArchiveExtended
            if (store == null) return logTool("queryHistory", "topic=$topic", "No archive store for group '$group'")

            val startInstant = startTime?.let { Instant.parse(it) }
            val endInstant = endTime?.let { Instant.parse(it) }
            val resolvedLimit = limit ?: 100

            logger.info("queryHistory: resolved archive store type = ${store.getType()} (${store.javaClass.name}) for group '$group'. calling getHistory with: topic='$topic', startTime=$startInstant, endTime=$endInstant, limit=$resolvedLimit")

            val r = store.getHistory(
                topic = topic,
                startTime = startInstant,
                endTime = endInstant,
                limit = resolvedLimit
            )
            // Convert to CSV: more token-efficient for LLMs than JSON
            val sb = StringBuilder()
            sb.appendLine("topic,time,value")
            for (i in 0 until r.size()) {
                val row = r.getJsonObject(i) ?: continue
                val topic_ = row.getString("topic") ?: ""
                val ts = row.getValue("timestamp")
                val time = if (ts is Number) Instant.ofEpochMilli(ts.toLong()).toString() else ts?.toString() ?: ""
                val value = when (val p = row.getValue("payload")) {
                    null -> row.getString("payload_base64")?.let { String(java.util.Base64.getDecoder().decode(it), Charsets.UTF_8) } ?: ""
                    is String -> p
                    else -> p.toString()
                }
                sb.appendLine("$topic_,$time,$value")
            }
            sb.toString().trimEnd()
        } catch (e: Exception) {
            logger.warning("queryHistory error: ${e.message}")
            "Error: ${e.message}"
        }
        return logTool("queryHistory", "topic=$topic, start=$startTime, end=$endTime, limit=$limit", result)
    }

    // --- Agent Notes (persistent key/value memory via retained MQTT messages) ---

    private val notesPrefix = "a2a/v1/$a2aOrg/$a2aSite/agents/$agentName/memory"

    private fun noteTopic(key: String): String? = "$notesPrefix/$key".takeIf {
        key.isNotBlank() && !key.startsWith('/') && !key.endsWith('/') && isValidTopicName(it)
    }

    @Tool("Save a note to persistent memory. Use this to remember observations, decisions, or learned information across invocations. Keys can be hierarchical (e.g., 'decisions/heater', 'observations/2024-03-20').")
    fun saveNote(
        @P("A descriptive key for the note (e.g., 'last_decision', 'user_preference/threshold')") key: String,
        @P("The content to store (text or JSON)") content: String
    ): String {
        val topic = noteTopic(key) ?: return logTool("saveNote", "key=$key", "Invalid note key.")
        val result = try {
            val msg = BrokerMessage(agentClientId, topic, content).cloneWithRetainFlag(true)
            if (messagePublisher(msg)) "Saved note '$key'"
            else "Error saving note: broker session handler unavailable."
        } catch (e: Exception) {
            logger.warning("saveNote error: ${e.message}")
            "Error saving note: ${e.message}"
        }
        return logTool("saveNote", "key=$key", result)
    }

    @Tool("Recall a previously saved note by its exact key.")
    fun recallNote(
        @P("The exact key of the note to retrieve") key: String
    ): String {
        val topic = noteTopic(key) ?: return logTool("recallNote", "key=$key", "Invalid note key.")
        val result = try {
            val store = retainedStore ?: Monster.getRetainedStore()
            if (store == null) return logTool("recallNote", "key=$key", "No retained store available")
            val msg = store[topic]
            if (msg != null) {
                msg.getPayloadAsString()
            } else {
                "No note found for key '$key'"
            }
        } catch (e: Exception) {
            logger.warning("recallNote error: ${e.message}")
            "Error recalling note: ${e.message}"
        }
        return logTool("recallNote", "key=$key", result)
    }

    @Tool("Search for saved notes matching a pattern. Use MQTT wildcards: + for single level, # for all sub-levels. Example: 'decisions/#' finds all decision notes.")
    fun searchNotes(
        @P("Search pattern relative to the notes namespace (e.g., '#' for all, 'decisions/#', '+/temperature')") pattern: String
    ): String {
        val result = try {
            val fullPattern = "$notesPrefix/$pattern"
            if (pattern.isBlank() || !MqttValidation.isValidTopicFilter(fullPattern)) {
                return logTool("searchNotes", "pattern=$pattern", "Invalid note search pattern.")
            }
            val store = retainedStore ?: Monster.getRetainedStore()
            if (store == null) return logTool("searchNotes", "pattern=$pattern", "No retained store available")
            val results = JsonArray()
            var count = 0
            store.findMatchingMessages(fullPattern) { msg ->
                if (count < 100) {
                    val key = msg.topicName.removePrefix("$notesPrefix/")
                    results.add(JsonObject()
                        .put("key", key)
                        .put("content", msg.getPayloadAsJsonValueOrString())
                        .put("timestamp", msg.time.toString())
                    )
                    count++
                    true
                } else false
            }
            if (results.isEmpty) "No notes found matching '$pattern'" else results.encodePrettily()
        } catch (e: Exception) {
            logger.warning("searchNotes error: ${e.message}")
            "Error searching notes: ${e.message}"
        }
        return logTool("searchNotes", "pattern=$pattern", result)
    }

    @Tool("Delete a previously saved note by its exact key.")
    fun deleteNote(
        @P("The exact key of the note to delete") key: String
    ): String {
        val topic = noteTopic(key) ?: return logTool("deleteNote", "key=$key", "Invalid note key.")
        val result = try {
            // Publishing an empty retained message deletes the retained entry
            val msg = BrokerMessage(
                Utils.getUuid(), 0, topic, ByteArray(0), 0,
                isRetain = true, isDup = false, isQueued = false, clientId = agentClientId
            )
            if (messagePublisher(msg)) "Deleted note '$key'"
            else "Error deleting note: broker session handler unavailable."
        } catch (e: Exception) {
            logger.warning("deleteNote error: ${e.message}")
            "Error deleting note: ${e.message}"
        }
        return logTool("deleteNote", "key=$key", result)
    }

    // --- Agent Orchestration Tools (A2A over MQTT) ---

    @Tool("List all available AI agents in the system. Returns their names, descriptions, skills, and current status.")
    fun listAgents(): String {
        val result = try {
            val store = Monster.getRetainedStore()
                ?: return logTool("listAgents", "", "No retained store available")
            val agents = JsonArray()
            var count = 0
            store.findMatchingMessages("a2a/v1/$a2aOrg/$a2aSite/discovery/+") { msg ->
                if (count < 100) {
                    try {
                        val card = JsonObject(String(msg.payload, Charsets.UTF_8))
                        agents.add(JsonObject()
                            .put("name", card.getString("name"))
                            .put("description", card.getString("description"))
                            .put("tags", card.getJsonArray("tags", JsonArray()))
                            .put("status", card.getString("status"))
                            .put("skills", card.getValue("skills"))
                            .put("triggerType", card.getString("triggerType"))
                            .put("provider", card.getString("provider"))
                            .put("model", card.getString("model"))
                        )
                    } catch (e: Exception) {
                        // Skip malformed agent cards
                    }
                    count++
                    true
                } else false
            }
            // Filter out self
            val filtered = JsonArray()
            for (i in 0 until agents.size()) {
                val agent = agents.getJsonObject(i)
                val name = agent.getString("name")
                val tags = agent.getJsonArray("tags", JsonArray()).filterIsInstance<String>()
                if (!canAccessAgent(name, tags)) continue
                filtered.add(agent)
            }
            if (filtered.isEmpty) "No agents found" else filtered.encodePrettily()
        } catch (e: Exception) {
            logger.warning("listAgents error: ${e.message}")
            "Error listing agents: ${e.message}"
        }
        return logTool("listAgents", "", result)
    }

    @Tool("Get the full Agent Card for a specific agent, including its capabilities, skills, and configuration details.")
    fun getAgentCard(
        @P("The name of the agent to look up") targetAgent: String
    ): String {
        val result = try {
            if (targetAgent == agentName) {
                return logTool("getAgentCard", "agent=$targetAgent", "Agent '$targetAgent' cannot look up itself.")
            }
            if (isolatedAgent) {
                return logTool("getAgentCard", "agent=$targetAgent", "Agent '$agentName' is isolated and cannot see other agents.")
            }
            if (!subAgentsAllowAll && subAgents.isNotEmpty() && targetAgent !in subAgents) {
                return logTool("getAgentCard", "agent=$targetAgent", "Agent '$targetAgent' is not in this agent's sub-agents list. Available: $subAgents")
            }
            val store = Monster.getRetainedStore()
                ?: return logTool("getAgentCard", "agent=$targetAgent", "No retained store available")
            val msg = store["a2a/v1/$a2aOrg/$a2aSite/discovery/$targetAgent"]
            if (msg != null) {
                val card = JsonObject(String(msg.payload, Charsets.UTF_8))
                val tags = card.getJsonArray("tags", JsonArray()).filterIsInstance<String>()
                if (visibleAgentTags.isNotEmpty() && tags.intersect(visibleAgentTags.toSet()).isEmpty()) {
                    "Agent '$targetAgent' is not visible to this agent's tag filter. Required tags: $visibleAgentTags"
                } else {
                    msg.getPayloadAsString()
                }
            } else {
                "No agent card found for '$targetAgent'"
            }
        } catch (e: Exception) {
            logger.warning("getAgentCard error: ${e.message}")
            "Error: ${e.message}"
        }
        return logTool("getAgentCard", "agent=$targetAgent", result)
    }

    @Tool("Send a task to another agent and wait for its answer, which is returned as the tool result. Independent tasks to different agents can be requested in parallel. Use listAgents() first to discover available agents.")
    fun invokeAgent(
        @P("The name of the target agent to invoke") targetAgent: String,
        @P("The task input/instruction to send to the agent") input: String,
        @P("Optional: specific skill to invoke on the target agent") skill: String?
    ): String {
        val result = try {
            if (targetAgent == agentName) {
                return logTool("invokeAgent", "target=$targetAgent", "Agent '$targetAgent' cannot invoke itself.")
            }
            if (isolatedAgent) {
                return logTool("invokeAgent", "target=$targetAgent", "Agent '$agentName' is isolated and cannot invoke other agents.")
            }
            if (!subAgentsAllowAll && subAgents.isNotEmpty() && targetAgent !in subAgents) {
                return logTool("invokeAgent", "target=$targetAgent", "Agent '$targetAgent' is not in this agent's sub-agents list. Available: $subAgents")
            }
            val callStack = getCurrentCallStack?.invoke() ?: emptyList()
            if (targetAgent in callStack) {
                return logTool("invokeAgent", "target=$targetAgent", "Circular invocation detected: Agent '$targetAgent' is already in active call stack: $callStack.")
            }
            if (callStack.size >= maxCallDepth) {
                return logTool("invokeAgent", "target=$targetAgent", "Maximum agent call depth ($maxCallDepth) exceeded. Call stack: $callStack.")
            }
            if (visibleAgentTags.isNotEmpty()) {
                val store = Monster.getRetainedStore()
                    ?: return logTool("invokeAgent", "target=$targetAgent", "No retained store available to verify agent tags")
                val discovery = store["a2a/v1/$a2aOrg/$a2aSite/discovery/$targetAgent"]
                    ?: return logTool("invokeAgent", "target=$targetAgent", "Agent '$targetAgent' has no discovery card and is not visible to this agent.")
                val targetTags = try {
                    JsonObject(String(discovery.payload, Charsets.UTF_8))
                        .getJsonArray("tags", JsonArray())
                        .filterIsInstance<String>()
                } catch (_: Exception) {
                    emptyList()
                }
                if (targetTags.intersect(visibleAgentTags.toSet()).isEmpty()) {
                    return logTool("invokeAgent", "target=$targetAgent", "Agent '$targetAgent' is not visible to this agent's tag filter. Required tags: $visibleAgentTags")
                }
            }

            val taskId = Utils.getUuid()
            val replyTo = "a2a/v1/$a2aOrg/$a2aSite/agents/$agentName/inbox/$taskId"

            // Publish task to target agent's inbox
            val taskJson = JsonObject()
                .put("taskId", taskId)
                .put("input", input)
                .put("replyTo", replyTo)
                .put("callerAgent", agentName)
                .put("callStack", JsonArray(callStack + agentName))
            val parentTaskId = getCurrentTaskId?.invoke()
            if (parentTaskId != null) taskJson.put("parentTaskId", parentTaskId)
            if (skill != null) taskJson.put("skill", skill)

            // Register the pending task (and its wait handle) before publishing so a fast reply is never lost
            registerPendingTask?.invoke(taskId, targetAgent, input)

            val targetTopic = "a2a/v1/$a2aOrg/$a2aSite/agents/$targetAgent/inbox/$taskId"
            val published = try {
                publishTask(targetTopic, taskJson.encode())
            } catch (e: Exception) {
                cancelPendingTask?.invoke(taskId)
                throw e
            }
            if (!published) {
                cancelPendingTask?.invoke(taskId)
                return logTool("invokeAgent", "target=$targetAgent", "Error: could not send task to agent '$targetAgent' (broker session handler not available).")
            }
            logger.fine("Agent $agentName sent task $taskId to agent $targetAgent")

            if (awaitSubAgentResult != null) {
                awaitSubAgentResult.invoke(taskId, targetAgent, taskTimeoutSeconds)
            } else {
                "Task submitted to agent '$targetAgent' (taskId=$taskId). Response will arrive asynchronously."
            }
        } catch (e: Exception) {
            logger.warning("invokeAgent error: ${e.message}")
            "Error invoking agent '$targetAgent': ${e.message}"
        }
        return logTool("invokeAgent", "target=$targetAgent, input=${input.take(200)}", result)
    }

    private fun publishTask(topic: String, payload: String): Boolean {
        taskPublisher?.let { return it(topic, payload) }
        val sessionHandler = Monster.getSessionHandler() ?: return false
        sessionHandler.publishMessage(BrokerMessage(agentClientId, topic, payload))
        return true
    }

    @Tool("Get the health status of a specific agent, including uptime metrics and error counts.")
    fun getAgentHealth(
        @P("The name of the agent to check") agentName: String
    ): String {
        val result = try {
            val store = Monster.getRetainedStore()
                ?: return logTool("getAgentHealth", "agent=$agentName", "No retained store available")
            val msg = store["a2a/v1/$a2aOrg/$a2aSite/agents/$agentName/health"]
            if (msg != null) {
                msg.getPayloadAsString()
            } else {
                "No health data found for agent '$agentName'"
            }
        } catch (e: Exception) {
            logger.warning("getAgentHealth error: ${e.message}")
            "Error: ${e.message}"
        }
        return logTool("getAgentHealth", "agent=$agentName", result)
    }

}
