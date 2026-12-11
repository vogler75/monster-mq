package at.rocworks.extensions

import at.rocworks.Const
import at.rocworks.Monster
import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.ArchiveGroup
import at.rocworks.handlers.ArchiveHandler
import at.rocworks.stores.IMessageArchive
import at.rocworks.stores.IMessageArchiveExtended
import at.rocworks.stores.IMessageStore
import at.rocworks.stores.IMessageStoreExtended
import at.rocworks.stores.MessageArchiveType
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.time.Instant
import java.util.concurrent.Callable

class McpHandler(
    private val vertx: Vertx,
    private val retainedStore: IMessageStore,
    private val archiveHandler: ArchiveHandler,
    private val dataCatalogStore: at.rocworks.stores.IDataCatalogStore?
) {
    private val logger = Utils.getLogger(this::class.java)

    private val tools: MutableMap<String, AsyncTool> = HashMap<String, AsyncTool>()

    companion object {
        private const val DEFAULT_ARCHIVE_GROUP = "Default"
        // Explicit allowlist: local agent credentials don't authorize writes or raw SQL.
        private val LOCAL_AGENT_TOOLS = setOf(
            "get-datacatalog-types", "get-datacatalog-instances", "get-datacatalog-relations",
            "list-archive-groups", "find-topics-by-name", "find-topics-by-description", "get-topic-value",
            "query-message-archive", "query-message-archive-aggregated"
        )

        private const val JSONRPC_VERSION = "2.0"
        private const val PROTOCOL_VERSION = "2024-11-05"

        const val JSONRPC_METHOD_NOT_FOUND = -32601
        const val JSONRPC_INVALID_ARGUMENT = -32602
        const val JSONRPC_INTERNAL_ERROR = -32603

        val MCP_ARCHIVE_TABLE = Const.MCP_ARCHIVE_GROUP.lowercase()+"archive"
    }

    data class AsyncTool(
        val name: String,
        val description: String,
        val inputSchema: JsonObject,
        val handler: AsyncToolHandler,
        val annotations: JsonObject
    )

    init {
        registerTools()
        logStoreWarnings()
    }

    /**
     * Get an archive group by name. Defaults to "Default" if no name is provided.
     */
    private fun getArchiveGroup(name: String? = null): ArchiveGroup? {
        val groupName = name ?: DEFAULT_ARCHIVE_GROUP
        return archiveHandler.getDeployedArchiveGroups()[groupName]
    }

    /**
     * Check if the default archive group supports SQL queries.
     * SQL is supported by PostgreSQL, CrateDB, and SQLite but NOT by MongoDB or Kafka.
     */
    private fun defaultArchiveSupportsSql(): Boolean {
        val defaultArchiveGroup = getArchiveGroup() ?: return false
        return when (defaultArchiveGroup.getArchiveType()) {
            MessageArchiveType.POSTGRES, MessageArchiveType.CRATEDB, MessageArchiveType.QUESTDB, MessageArchiveType.SQLITE -> true
            MessageArchiveType.MONGODB, MessageArchiveType.NONE, MessageArchiveType.WINCCOA -> false
        }
    }

    private fun logStoreWarnings() {
        val defaultArchiveGroup = getArchiveGroup()
        val warnings = mutableListOf<String>()

        if (retainedStore !is IMessageStoreExtended) {
            warnings.add("Retained store is not extended - find-topics-by-name and find-topics-by-description tools will return empty results")
        }

        if (defaultArchiveGroup == null) {
            warnings.add("Default archive group '$DEFAULT_ARCHIVE_GROUP' is not available - some tools may not work")
        } else {
            if (defaultArchiveGroup.lastValStore == null || defaultArchiveGroup.lastValStore !is IMessageStoreExtended) {
                warnings.add("Default archive group message store is not available or not extended - get-topic-value tool may have limited functionality")
            }

            if (defaultArchiveGroup.archiveStore == null || defaultArchiveGroup.archiveStore !is IMessageArchiveExtended) {
                warnings.add("Default archive group archive store is not extended - query-message-archive and query-message-archive-by-sql tools will not be available")
            }
        }

        if (warnings.isNotEmpty()) {
            warnings.forEach { warning -> logger.warning("$warning") }
        } else {
            logger.info("All MCP stores are fully extended - all tools will be available")
        }
    }

    private fun createResponse(id: Any?, result: JsonObject?): JsonObject {
        return JsonObject()
            .put("jsonrpc", JSONRPC_VERSION)
            .put("id", id)
            .put("result", result)
    }

    private fun createErrorResponse(id: Any?, code: Int, message: String?): JsonObject {
        val error = JsonObject()
            .put("code", code)
            .put("message", message)

        return JsonObject()
            .put("jsonrpc", JSONRPC_VERSION)
            .put("id", id)
            .put("error", error)
    }

    fun interface AsyncToolHandler {
        fun handle(arguments: JsonObject): Future<JsonArray>
    }

    internal class McpException(val code: Int, message: String) : RuntimeException(message)

    fun registerTool(tool: AsyncTool) {
        tools.put(tool.name, tool)
    }

    private fun readOnlyToolAnnotations(title: String): JsonObject {
        return JsonObject()
            .put("title", title)
            .put("readOnlyHint", true)
            .put("destructiveHint", false)
            .put("idempotentHint", true)
            .put("openWorldHint", false)
    }

    private fun writeToolAnnotations(title: String, destructive: Boolean): JsonObject {
        return JsonObject()
            .put("title", title)
            .put("readOnlyHint", false)
            .put("destructiveHint", destructive)
            .put("idempotentHint", false)
            .put("openWorldHint", false)
    }

    fun handleRequest(request: JsonObject, localAgent: Boolean = false): Future<JsonObject> {
        val method = request.getString("method")
        val id = request.getValue("id")
        val params = (request.getValue("params") as? JsonObject) ?: JsonObject()

        logger.fine("Handling MCP request: method=$method, id=$id, params=$params")

        // Handle notifications (messages without id) - these should not return responses
        if (id == null) {
            if (method.isNullOrBlank()) {
                logger.fine("Ignoring MCP message without id or method")
                return Future.succeededFuture(null)
            }
            return handleNotification(method, params)
        }

        try {
            val resultFuture = when (method) {
                "initialize" -> Future.succeededFuture(handleInitialize(params))
                "tools/list" -> Future.succeededFuture(handleListTools(localAgent))
                "tools/call" -> handleCallToolAsync(params, localAgent)
                "resources/list" -> Future.succeededFuture(handleListResources())
                "resources/read" -> handleReadResource(params)
                "prompts/list" -> Future.succeededFuture(handleListPrompts())
                "prompts/get" -> handleGetPrompt(params)
                "ping" -> Future.succeededFuture(JsonObject())
                else -> Future.failedFuture(
                    McpException(
                        JSONRPC_METHOD_NOT_FOUND,
                        "Method not found"
                    )
                )
            }

            return resultFuture.map { result: JsonObject ->
                createResponse(id, result)
            }.recover { error: Throwable? ->
                val errorResponse: JsonObject = if (error is McpException) {
                    createErrorResponse(id, error.code, error.message)
                } else {
                    createErrorResponse(id, JSONRPC_INTERNAL_ERROR, "Internal error: " + error!!.message)
                }
                Future.succeededFuture(errorResponse)
            }
        } catch (e: Exception) {
            val errorResponse = createErrorResponse(id, JSONRPC_INTERNAL_ERROR, "Internal error: " + e.message)
            return Future.succeededFuture(errorResponse)
        }
    }

    /**
     * Handles MCP notifications (one-way client-to-server JSON-RPC messages without an id).
     * Per JSON-RPC 2.0 and MCP specifications, notifications never return a response and
     * unrecognized or inapplicable notifications must be ignored gracefully.
     */
    private fun handleNotification(method: String, params: JsonObject): Future<JsonObject> {
        when (method) {
            "notifications/initialized" ->
                logger.info("Client initialized notification received")
            "notifications/cancelled" ->
                logger.info("Request cancelled notification received")
            "notifications/roots/list_changed" ->
                logger.fine("Client roots list changed notification received (ignored - server does not use roots)")
            "notifications/progress" ->
                logger.fine("Progress notification received: $params")
            else ->
                logger.fine("Ignoring unhandled MCP notification: $method")
        }

        // Return null to indicate no response should be sent for notifications
        return Future.succeededFuture(null)
    }

    private fun handleInitialize(params: JsonObject?): JsonObject {
        val capabilities = JsonObject()
            .put("tools", JsonObject())
            .put("resources", JsonObject().put("subscribe", false).put("listChanged", false))
            .put("prompts", JsonObject().put("listChanged", false))

        val serverInfo = JsonObject()
            .put("name", "monstermq-mcp-server")
            .put("version", "1.0.0")

        return JsonObject()
            .put("protocolVersion", PROTOCOL_VERSION)
            .put("capabilities", capabilities)
            .put("serverInfo", serverInfo)
    }

    private fun handleListTools(localAgent: Boolean): JsonObject {
        val toolsArray = JsonArray()
        // Sort tools by name for consistent ordering
        for (tool in tools.values.sortedBy { it.name }) {
            if (localAgent && tool.name !in LOCAL_AGENT_TOOLS) continue
            val toolInfo = JsonObject()
                .put("name", tool.name)
                .put("description", tool.description)
            toolInfo.put("inputSchema", tool.inputSchema)
            toolInfo.put("annotations", tool.annotations)
            toolsArray.add(toolInfo)
        }

        return JsonObject().put("tools", toolsArray)
    }

    private fun handleListResources(): JsonObject {
        // Return a sample resource - server status information
        val resourcesArray = JsonArray()

        val serverStatusResource = JsonObject()
            .put("uri", "monster://server/status")
            .put("name", "Server Status")
            .put("description", "Current server status and information")
            .put("mimeType", "application/json")

        resourcesArray.add(serverStatusResource)

        return JsonObject().put("resources", resourcesArray)
    }

    private fun handleReadResource(params: JsonObject): Future<JsonObject> {
        val uri = params.getString("uri")
        if (uri == null) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "URI parameter required"))
        }

        return when (uri) {
            "monster://server/status" -> {
                val status = JsonObject()
                    .put("status", "running")
                    .put("tools_count", tools.size)

                // Return proper resource contents format
                val contents = JsonArray().add(
                    JsonObject()
                        .put("uri", uri)
                        .put("mimeType", "application/json")
                        .put("text", status.encodePrettily())
                )

                Future.succeededFuture(JsonObject().put("contents", contents))
            }
            else -> Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Resource not found: $uri"))
        }
    }

    private fun handleListPrompts(): JsonObject {
        // No prompts currently implemented
        return JsonObject().put("prompts", JsonArray())
    }

    private fun handleGetPrompt(params: JsonObject): Future<JsonObject> {
        val name = params.getString("name") ?: return Future.failedFuture(
            McpException(JSONRPC_INVALID_ARGUMENT, "Name parameter required")
        )
        return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Prompt not found: $name"))
    }

    private fun handleCallToolAsync(params: JsonObject, localAgent: Boolean): Future<JsonObject> {
        val toolName = params.getString("name")
        val arguments = params.getJsonObject("arguments", JsonObject())


        val tool = tools[toolName]
        if (tool == null || (localAgent && toolName !in LOCAL_AGENT_TOOLS)) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Tool not found: $toolName"))
        }

        return tool.handler.handle(arguments)
            .map { contentArray: JsonArray ->
                JsonObject().put("content", contentArray)
            }
            .recover { error: Throwable ->
                // Return tool error within the result (not as MCP protocol error)
                val errorContent = JsonArray().add(
                    JsonObject()
                        .put("type", "text")
                        .put("text", "Error: " + error.message)
                )
                val errorResult = JsonObject()
                    .put("content", errorContent)
                    .put("isError", true)
                Future.succeededFuture(errorResult)
            }
    }

    // --------------------------------------------------------------------------------------------------------------
    // Tools
    // --------------------------------------------------------------------------------------------------------------

    private fun registerTools() {
        // Register tools
        registerTool(
            AsyncTool(
                "get-datacatalog-types",
                """
**Get Data Catalog Types**

Retrieves all Data Catalog Types.
Optional parameter: namespace (String).

Returns a JSON string of types.
                """.trimIndent(),
                JsonObject()
                    .put("type", "object")
                    .put("properties", JsonObject()
                        .put("namespace", JsonObject().put("type", "string").put("description", "Namespace to filter by"))
                    ),
                ::getDataCatalogTypes,
                readOnlyToolAnnotations("Get Data Catalog Types")
            )
        )
        
        registerTool(
            AsyncTool(
                "get-datacatalog-instances",
                """
**Get Data Catalog Instances**

Retrieves Data Catalog Instances.
Optional parameter: typeId (String).

Returns a JSON string of instances.
                """.trimIndent(),
                JsonObject()
                    .put("type", "object")
                    .put("properties", JsonObject()
                        .put("typeId", JsonObject().put("type", "string").put("description", "Type ID to filter by"))
                    ),
                ::getDataCatalogInstances,
                readOnlyToolAnnotations("Get Data Catalog Instances")
            )
        )
        
        registerTool(
            AsyncTool(
                "get-datacatalog-relations",
                """
**Get Data Catalog Relations**

Retrieves Data Catalog Relations.
Optional parameters: sourceId (String), targetId (String), relationType (String).

Returns a JSON string of relations.
                """.trimIndent(),
                JsonObject()
                    .put("type", "object")
                    .put("properties", JsonObject()
                        .put("sourceId", JsonObject().put("type", "string").put("description", "Source ID to filter by"))
                        .put("targetId", JsonObject().put("type", "string").put("description", "Target ID to filter by"))
                        .put("relationType", JsonObject().put("type", "string").put("description", "Relation Type to filter by"))
                    ),
                ::getDataCatalogRelations,
                readOnlyToolAnnotations("Get Data Catalog Relations")
            )
        )
        
        registerTool(
            AsyncTool(
                "list-archive-groups",
                """
**List Archive Groups**

Lists all available archive groups configured in the MonsterMQ broker. This is a discovery tool that helps you understand what data stores are available for querying historical MQTT messages.

**What is an Archive Group?**
- An archive group is a named collection of MQTT topics that are archived together
- Each archive group has its own database backend for storing historical messages
- Archive groups allow organizing topics by purpose, data retention needs, or access patterns
- The "Default" archive group is typically used for general-purpose archiving

**Return Value:**
A table with the following columns:
- `name`: The archive group name (use this value in the `archiveGroup` parameter of other tools)
- `archiveType`: The database backend type (POSTGRES, CRATEDB, MONGODB, SQLITE, or NONE)
- `lastValType`: The last value store type (MEMORY, HAZELCAST, POSTGRES, CRATEDB, MONGODB, SQLITE, or NONE)
- `topicFilter`: The MQTT topic patterns this group archives (comma-separated)

**Use Cases:**
- Discover available archive groups before querying historical data
- Understand which database backend is used for each archive group
- Identify the correct archive group name to use in other tool calls
- Check topic filters to understand what data each group contains

**Best Practices:**
- Call this tool first when working with a new MonsterMQ installation
- Use the returned archive group names in the `archiveGroup` parameter of other tools
- Note the database type to understand SQL compatibility (POSTGRES, CRATEDB, SQLITE support SQL; MONGODB does not)
                """.trimIndent(),
                JsonObject()
                    .put("type", "object")
                    .put("properties", JsonObject()),
                ::listArchiveGroups,
                readOnlyToolAnnotations("List Archive Groups")
            )
        )
        registerTool(
            AsyncTool(
                "find-topics-by-name",
                """
**Find Topics by Name**

Searches for topics (also called tags or datapoints) using name patterns with wildcard support. 
This tool helps locate specific data streams or topic hierarchies within a messaging or data system.

**MQTT Context:**
- Topics are MQTT topic strings that follow standard MQTT conventions
- Also known as "tags" or "datapoints" in industrial/IoT contexts
- Represents real-time data streams from sensors, devices, or applications
- Values are the payloads published to these MQTT topics

**Topic Structure:**
- Topics use a hierarchical naming convention with forward slashes as separators (e.g., `sensors/temperature/bedroom`)
- Each level represents a category or subcategory, creating a tree-like organization
- Topics function as unique identifiers for data streams, messages, or monitoring points

**Wildcard Patterns:**
- Use `*` to match any sequence of characters (zero or more)
- Use `+` to match exactly one character (single character wildcard)
- Without wildcards, performs a **substring search** (finds topics containing the text anywhere)
- `Meter` - matches any topic containing "Meter" (e.g., `sensors/Meter_Input`, `Meter/value`)
- `*-Meter` - matches topics ending with "-Meter" (anchored pattern)
- `Meter*` - matches topics starting with "Meter" (anchored pattern)
- `sensors/*/temperature` - matches temperature topics under sensors with one level between
- `Meter_+` - matches `Meter_A`, `Meter_B`, etc. (single char after underscore)
- Case sensitivity is configurable (default: case-insensitive)

**Namespace Filtering:**
- Optional namespace parameter limits search scope to topics with a specific prefix
- Useful for filtering large topic hierarchies by system, device, or category
- Example: namespace `production` only searches topics starting with `production`

**Archive Group:**
- Optional archiveGroup parameter specifies which archive group to search
- Defaults to "Default" if not specified
- Each archive group contains its own message store with different topics

**Best Practices:**
- Start with broader patterns and narrow down if needed
- Use namespace filtering for large systems to improve performance
- Consider the hierarchical structure when designing search patterns
- Combine with other topic tools for comprehensive data exploration
                """.trimIndent(),
                JsonObject()
                    .put("type", "object")
                    .put(
                        "properties", JsonObject()
                            .put(
                                "name", JsonObject()
                                    .put("type", "string")
                                    .put("description", "Name to search for topics")
                            )
                            .put("ignoreCase", JsonObject()
                                .put("type", "boolean")
                                .put("description", "Whether to ignore case when matching names")
                                .put("default", true)
                            )
                            .put("namespace", JsonObject()
                                .put("type", "string")
                                .put("description", "Optional namespace to limit the search to a specific topic prefix")
                            )
                            .put("archiveGroup", JsonObject()
                                .put("type", "string")
                                .put("description", "Optional archive group name (defaults to 'Default')")
                            )
                            .put("limit", JsonObject()
                                .put("type", "integer")
                                .put("description", "Maximum number of topics to return (default: 10000, max: 10000)")
                                .put("default", 10000)
                            )
                            .put("includePayload", JsonObject()
                                .put("type", "boolean")
                                .put("description", "Whether to include the current payload in the result table")
                                .put("default", false)
                            )
                    )
                    .put("required", JsonArray().add("name")),
                ::findTopicsByNameTool,
                readOnlyToolAnnotations("Find Topics by Name")
            )
        )
        registerTool(
            AsyncTool(
                "find-topics-by-description",
                """
**Find Topics by Description**

Searches for topics (also called tags or datapoints) by matching patterns against their description text using regex expressions. 
This tool helps discover relevant data streams based on their descriptive content rather than their hierarchical names.

**MQTT Context:**
- Topics are MQTT topic strings that follow standard MQTT conventions
- Also known as "tags" or "datapoints" in industrial/IoT contexts
- Represents real-time data streams from sensors, devices, or applications
- Values are the payloads published to these MQTT topics

**Topic Structure:**
- Topics use a hierarchical naming convention with forward slashes as separators (e.g., `sensors/temperature/bedroom`)
- Each topic has an associated description that explains its purpose or content
- This tool searches the description text, not the topic name itself

**Regex Pattern Matching:**
- Use standard regex patterns to match description content
- `.*postgres.*|.*database.*` - matches topics with descriptions containing "postgres" or "database"
- `temperature.*sensor` - matches descriptions starting with "temperature" and containing "sensor"
- `(cpu|memory).*usage` - matches descriptions about CPU or memory usage
- `error.*level.*[0-9]+` - matches error descriptions with numeric levels
- Case sensitivity is configurable (default: case-insensitive)

**Wildcard Usage:**
- Include wildcards (`.*`) in your regex patterns for flexible matching
- `.*keyword.*` - matches any description containing "keyword"
- Use `|` for OR conditions: `.*wifi.*|.*bluetooth.*`
- Use `^` and "\$" for exact start/end matching: "^System.*" matches descriptions starting with "System"

**Namespace Filtering:**
- Optional namespace parameter limits search to topics under a specific hierarchy
- Example: namespace `production/sensors` only searches sensor topics in production
- Combines with regex patterns for precise filtering

**Archive Group:**
- Optional archiveGroup parameter specifies which archive group to search
- Defaults to "Default" if not specified
- Each archive group contains its own retained store with different topics

**Best Practices:**
- Start with simple patterns like `.*keyword.*` and refine as needed
- Use namespace filtering to narrow scope before applying complex regex
- Test patterns incrementally - complex regex can be hard to debug
- Consider case sensitivity settings for your use case
- Combine with name-based searches for comprehensive topic discovery
                """.trimIndent(),
                JsonObject()
                    .put("type", "object")
                    .put(
                        "properties", JsonObject()
                            .put(
                                "description", JsonObject()
                                    .put("type", "string")
                                    .put("description", "Description to search for topics, use wildcards like '*' or regex patterns")
                            )
                            .put("ignoreCase", JsonObject()
                                .put("type", "boolean")
                                .put("description", "Whether to ignore case when matching descriptions")
                                .put("default", true)
                            )
                            .put("namespace", JsonObject()
                                .put("type", "string")
                                .put("description", "Optional namespace to limit the search to a specific topic prefix")
                            )
                            .put("archiveGroup", JsonObject()
                                .put("type", "string")
                                .put("description", "Optional archive group name (defaults to 'Default')")
                            )
                    )
                    .put("required", JsonArray().add("description")),
                ::findTopicsByDescriptionTool,
                readOnlyToolAnnotations("Find Topics by Description")
            )
        )
        registerTool(
                AsyncTool(
                    "get-topic-value",
                    """
**Get Topic Value**

Retrieves the current or most recent values stored for one or more MQTT topics. This tool provides real-time access to the latest data points or messages published to MQTT topics (also referred to as tags or datapoints in some systems).

**MQTT Context:**
- Topics are MQTT topic strings that follow standard MQTT conventions
- Also known as "tags" or "datapoints" in industrial/IoT contexts
- Represents real-time data streams from sensors, devices, or applications
- Values are the payloads published to these MQTT topics

**Functionality:**
- Returns the most recently published values for the specified MQTT topics
- Provides current state information for data streams, sensors, or message queues
- Shows the actual message payload content, not just metadata about the topics
- Supports both single and multiple topic queries using a unified array interface

**Input:**
- **topics** (required): An array of MQTT topic strings
  - For single topic: `["sensors/temperature/bedroom"]`
  - For multiple topics: `["sensors/temperature/bedroom", "sensors/humidity/bedroom", "devices/thermostat/01/status"]`
- Each topic in the array must be an exact MQTT topic string
- Topic names are case-sensitive and must match exactly
- Use forward slashes to specify the complete topic path following MQTT standards

**Use Cases:**
- Check single sensor reading: `["sensors/temperature/living_room"]`
- Get single device status: `["devices/thermostat/01/status"]`
- Retrieve single configuration value: `["config/database/connection_string"]`
- Monitor single real-time metric: `["metrics/performance/response_time"]`
- Read single IoT device data: `["home/lights/kitchen/brightness"]`
- Bulk retrieval of related topics: `["sensors/temperature/bedroom", "sensors/humidity/bedroom", "sensors/co2/bedroom"]`
- Monitor complete system state: `["devices/thermostat/status", "sensors/temperature/all_rooms", "system/power/status"]`

**Return Value:**
- An object/map with topic names as keys and their corresponding values
- Each value is the actual MQTT message payload for that topic (could be number, string, JSON object, etc.)
- Topics that don't exist or have no retained messages will have null values
- Timestamp information may be included depending on the MQTT broker configuration
- For single topic queries, you'll get an object with one key-value pair

**Best Practices:**
- Use find-topics tools first to discover available MQTT topic names
- Ensure topic names follow MQTT naming conventions and hierarchy
- Consider that values represent point-in-time MQTT messages that may change rapidly
- For historical MQTT message analysis, use the message archive tool instead
- Remember that MQTT topics without retained messages may return no value
- Group related topics together in the array for efficient bulk retrieval
- Even for single topics, always pass them as an array with one element

**Archive Group:**
- Optional archiveGroup parameter specifies which archive group to query
- Defaults to "Default" if not specified
- Each archive group maintains its own last value store

**Error Handling:**
- Verify MQTT topics exist and are accessible before attempting to get their values
- Handle cases where topics may not have any retained messages
- Individual topics in the array may fail while others succeed
- Check the returned object for null values indicating missing or unavailable topics
                """.trimIndent(),
JsonObject()
                    .put("type", "object")
                    .put(
                        "properties", JsonObject()
                            .put(
                                "topics", JsonObject()
                                    .put("type", "array")
                                    .put("items", JsonObject().put("type", "string"))
                                    .put("description", "Array of topics to get the values for")
                            )
                            .put("archiveGroup", JsonObject()
                                .put("type", "string")
                                .put("description", "Optional archive group name (defaults to 'Default')")
                            )
                    )
                    .put("required", JsonArray().add("topics")),
                ::getTopicValueTool,
                readOnlyToolAnnotations("Get Topic Value")
            )
        )
        registerTool(
            AsyncTool(
                "set-topic-value",
                """
**Set Topic Value**

Publishes a value to an MQTT topic. This tool allows you to send data or commands to devices, sensors, or any system subscribed to the specified topic.

**MQTT Context:**
- Publishing sends a message to all subscribers of the given topic
- Topics follow standard MQTT naming conventions with forward-slash hierarchy
- The message is distributed through the broker to all matching subscribers

**Input:**
- **topic** (required): The MQTT topic to publish to (e.g., "devices/thermostat/01/setpoint")
- **payload** (required): The message payload as text or JSON string
- **retained** (optional): If true, the broker stores the message as the last known value for the topic (default: false)
- **qos** (optional): Quality of Service level 0, 1, or 2 (default: 0)

**Use Cases:**
- Send commands to devices: `topic: "devices/light/01/command", payload: "ON"`
- Update configuration: `topic: "config/threshold", payload: "42.5"`
- Send JSON data: `topic: "sensors/data", payload: "{\"temp\": 22.5}"`
- Set retained values: `topic: "status/system", payload: "online", retained: true`

**Return Value:**
- Confirmation that the message was published successfully, or an error message
                """.trimIndent(),
                JsonObject()
                    .put("type", "object")
                    .put(
                        "properties", JsonObject()
                            .put(
                                "topic", JsonObject()
                                    .put("type", "string")
                                    .put("description", "The MQTT topic to publish to")
                            )
                            .put(
                                "payload", JsonObject()
                                    .put("type", "string")
                                    .put("description", "The message payload (text or JSON)")
                            )
                            .put(
                                "retained", JsonObject()
                                    .put("type", "boolean")
                                    .put("description", "Whether to retain the message (default: false)")
                            )
                            .put(
                                "qos", JsonObject()
                                    .put("type", "integer")
                                    .put("description", "Quality of Service level: 0, 1, or 2 (default: 0)")
                            )
                    )
                    .put("required", JsonArray().add("topic").add("payload")),
                ::setTopicValueTool,
                writeToolAnnotations("Set Topic Value", destructive = false)
            )
        )
        registerTool(
                AsyncTool(
                    "query-message-archive",
                    """
**Query Message Archive**

Retrieves historical MQTT messages for a specific topic within a specified time range. This tool enables analysis of message patterns, trends, and historical data from MQTT topics (also referred to as tags or datapoints).

**MQTT Context:**
- Queries archived MQTT messages from a specific topic
- Provides historical view of data streams, sensor readings, or device communications
- Useful for trend analysis, debugging, and historical reporting
- Messages are retrieved in chronological order within the specified time window

**Parameters:**

**topic** (required):
- The exact MQTT topic string to query (e.g., `sensors/temperature/bedroom`)
- Must match the topic name exactly (case-sensitive)
- Use forward slashes for hierarchical MQTT topic structure
- Single topic only - use multiple calls for multiple topics

**startTime** (optional):
- Start of the time range in ISO 8601 format
- Examples: `2024-01-15T10:30:00Z`, `2024-01-15T10:30:00.123Z`, `2024-01-15T10:30:00+02:00`
- If omitted, retrieves from the earliest available message
- Use UTC timezone (Z suffix) for consistent results across systems

**endTime** (optional):
- End of the time range in ISO 8601 format
- Same format as startTime: `2024-01-15T18:45:00Z`
- If omitted, retrieves up to the most recent message
- Must be after startTime if both are specified

**limit** (optional, default: 100):
- Maximum number of messages to return
- Helps prevent overwhelming responses for high-frequency topics
- Messages are returned chronologically, so you get the oldest messages first
- Increase limit for comprehensive historical analysis, decrease for quick sampling

**lastSeconds** (optional):
- Query messages from the last N seconds
- If specified, automatically sets startTime to (current time - N seconds) and endTime to current time
- Overrides any manually specified startTime and endTime parameters
- Convenient shorthand for recent data queries
- Example: `lastSeconds: 3600` retrieves messages from the last hour

**archiveGroup** (optional, defaults to "Default"):
- Specifies which archive group to query
- Each archive group has its own message archive
- Use this to query different data stores or environments

**Use Cases:**
- Analyze sensor data trends: `sensors/temperature/outdoor` over the last week
- Debug device behavior: `devices/thermostat/errors` during a specific incident
- Generate reports: `production/line1/output` for monthly reporting
- Monitor system performance: `system/cpu_usage` during peak hours
- Historical data export: retrieve all messages for backup or migration

**Return Value:**
- Array of historical MQTT messages with timestamps and payloads
- Each message includes the published timestamp and message content
- Messages are ordered chronologically (oldest first)

**Best Practices:**
- Use specific time ranges to avoid retrieving excessive data
- Start with smaller time windows and adjust limit as needed
- Consider system performance when querying high-frequency topics
- Use ISO 8601 format with explicit timezone information
- Combine with topic discovery tools to identify relevant topics first
- For real-time data, use the get-topic-value tool instead

**Example Queries:**
- Last 30 minutes: `lastSeconds: 1800`
- Last hour: `lastSeconds: 3600`
- Last 24 hours: `startTime: "2024-01-15T00:00:00Z"`, `endTime: "2024-01-16T00:00:00Z"`
- Specific incident window: `startTime: "2024-01-15T14:30:00Z"`, `endTime: "2024-01-15T15:00:00Z"`
- Sample recent data: `limit: 100` (no time range for most recent 100 messages)
                    """.trimIndent(),
                    JsonObject()
                        .put("type", "object")
                        .put(
                            "properties", JsonObject()
                                .put("topic", JsonObject()
                                     .put("type", "string")
                                     .put("description", "Topic to get the message archive for")
                                )
                                .put("startTime", JsonObject()
                                    .put("type", "string")
                                    .put("description", "Start time for the archive in ISO 8601 format")
                                )
                                .put("endTime", JsonObject()
                                    .put("type", "string")
                                    .put("description", "End time for the archive in ISO 8601 format")
                                )
                                .put("limit", JsonObject()
                                    .put("type", "integer")
                                    .put("description", "Maximum number of messages to return")
                                    .put("default", 100)
                                )
                                .put("lastSeconds", JsonObject()
                                    .put("type", "integer")
                                    .put("description", "Query messages from the last N seconds (overrides startTime and endTime)")
                                )
                                .put("archiveGroup", JsonObject()
                                    .put("type", "string")
                                    .put("description", "Optional archive group name (defaults to 'Default')")
                                )
                        )
                        .put("required", JsonArray().add("topic")),
                    ::queryMessageArchive,
                    readOnlyToolAnnotations("Query Message Archive")
                )
            )
        // Only register SQL tool if the default archive supports SQL queries (PostgreSQL, CrateDB, SQLite)
        // MongoDB does not support SQL queries
        if (defaultArchiveSupportsSql()) {
            registerTool(
                    AsyncTool(
                        "query-message-archive-by-sql",
                        """
**Query Message Archive by SQL**

Execute SQL queries against historical MQTT topic data stored in the $MCP_ARCHIVE_TABLE table. This tool enables advanced analysis of time-series IoT data through SQL aggregations, statistical operations, and complex filtering across multiple topics and time periods. **IMPORTANT: You MUST use the `get-topic-value` tool first to inspect the current payload structure of your topics before using this tool.**

**Supported Databases:**
- PostgreSQL (full support)
- CrateDB (PostgreSQL-compatible SQL)
- SQLite (SQLite SQL dialect)

**MQTT Context:**
- Queries the $MCP_ARCHIVE_TABLE table containing historical MQTT message data
- Provides flexible SQL-based analysis of sensor readings, device communications, and IoT data streams
- Useful for trend analysis, statistical reporting, cross-topic correlations, and data mining
- Supports complex aggregations and time-based grouping for comprehensive insights

**Database Schema:**
The $MCP_ARCHIVE_TABLE table contains the following columns:
- `topic` (text, NOT NULL) - MQTT topic path
- `time` (timestamptz, NOT NULL) - Message timestamp
- `payload_json` (jsonb) - JSON-formatted message payload **or plain number/string values**
- `qos` (int4) - MQTT Quality of Service level
- `retained` (bool) - Whether message was retained
- `client_id` (varchar) - MQTT client identifier
- `message_uuid` (varchar) - Unique message identifier
- Primary key: (topic, time)

**MANDATORY PREREQUISITE:**
**You MUST call `get-topic-value` first** to understand the payload structure:
- **If payload is JSON object:** Identify the specific key names containing numeric values (e.g., `temperature`, `humidity`, `value`)
- **If payload is plain number/string in JSON format:** The entire `payload_json` contains just a number or string value that can be converted directly
- **If payload is plain text/string:** Determine if the content can be converted to numeric for aggregations
- **If payload is binary:** Understand the data format before attempting text conversion

**Parameters:**

**sql** (required):
- SQL query string to execute against the $MCP_ARCHIVE_TABLE table
- Must only reference the '$MCP_ARCHIVE_TABLE' table - no other tables allowed
- Use standard SQL syntax with aggregation functions (AVG, MIN, MAX, COUNT, SUM)
- For JSON object data: use `payload_json->>'field_name'` for text or `(payload_json->>'field_name')::numeric` for numbers
- **For plain number/string in payload_json:** use `payload_json::text::numeric` or `(payload_json#>>'{}')::numeric` to convert directly
- Include proper WHERE clauses with time filters for performance
- Maximum query length: 8000 characters

**archiveGroup** (optional, defaults to "Default"):
- Specifies which archive group to query
- Each archive group has its own archive database table
- Use this to query different data stores or environments

**SQL Guidelines:**
- **Time-based grouping:** Use `date_trunc('hour'|'day'|'week'|'month', time)` for temporal aggregations
- **JSON object field extraction:** `payload_json->>'field_name'` for text, `(payload_json->>'field_name')::numeric` for numbers
- **Plain JSON values:** `payload_json::text::numeric` or `(payload_json#>>'{}')::numeric` when payload_json contains just a number/string
- **Multiple topics:** Use `topic IN ('topic1', 'topic2')` or `topic LIKE 'pattern%'`
- **Time filtering:** Always include `WHERE time >= 'start_date' AND time < 'end_date'` for performance
- **NULL handling:** Use `COALESCE()` or `IS NOT NULL` checks for payload fields
- **Result limiting:** Include `LIMIT` clause to prevent overwhelming responses

**Use Cases:**
- Calculate hourly/daily averages of sensor values across time ranges
- Find minimum/maximum values from multiple topics during specific periods
- Count message frequencies and detect communication patterns
- Analyze correlations between different MQTT topics
- Generate statistical reports with custom time groupings
- Identify data anomalies and outliers in historical data
- Export aggregated data for external analysis tools

**Return Value:**
- Query result set as structured data
- Column names and data types based on SELECT clause
- Rows ordered according to ORDER BY clause in query
- Error messages if query fails or violates security constraints

**Best Practices:**
- **CRITICAL: Always use `get-topic-value` tool first** to understand current data structure before writing historical queries
- **For JSON object payloads:** After inspecting with `get-topic-value`, use the exact key names you discovered
- **For plain number/string in JSON:** Use direct conversion methods like `payload_json::text::numeric`
- **For text/blob payloads:** Test numeric conversion on current values before applying to historical data
- Start with simple queries and add complexity incrementally
- Always include time range filters to improve query performance
- Test JSON field paths with small result sets before large aggregations
- Use appropriate data type casting when working with payload fields
- Consider using indexes on topic and time columns for better performance

**Example Queries:**
- Hourly temperature averages (after discovering 'temperature' key via `get-topic-value`): `SELECT date_trunc('hour', time) as hour, AVG((payload_json->>'temperature')::numeric) as avg_temp FROM $MCP_ARCHIVE_TABLE WHERE topic = 'sensors/temperature/room1' AND time >= NOW() - INTERVAL '24 hours' GROUP BY hour ORDER BY hour`
- **Plain number values:** `SELECT date_trunc('hour', time) as hour, AVG(payload_json::text::numeric) as avg_value FROM $MCP_ARCHIVE_TABLE WHERE topic = 'sensors/simple_value' AND time >= NOW() - INTERVAL '24 hours' GROUP BY hour ORDER BY hour`
- Daily message counts: `SELECT date_trunc('day', time) as day, COUNT(*) as msg_count FROM $MCP_ARCHIVE_TABLE WHERE topic LIKE 'devices/%' AND time >= '2024-01-01' GROUP BY day ORDER BY day`
- Multi-topic statistics (after identifying 'value' key): `SELECT topic, MIN((payload_json->>'value')::numeric) as min_val, MAX((payload_json->>'value')::numeric) as max_val FROM $MCP_ARCHIVE_TABLE WHERE topic IN ('sensor1', 'sensor2') AND time >= NOW() - INTERVAL '7 days' GROUP BY topic`
                        """.trimIndent(),
                        JsonObject()
                            .put("type", "object")
                            .put(
                                "properties", JsonObject()
                                    .put("sql", JsonObject()
                                        .put("type", "string")
                                        .put("description", "SQL query to execute against the message archive")
                                    )
                                    .put("archiveGroup", JsonObject()
                                        .put("type", "string")
                                        .put("description", "Optional archive group name (defaults to 'Default')")
                                    )
                            )
                            .put("required", JsonArray().add("sql")),
                        ::queryMessageArchiveBySql,
                        readOnlyToolAnnotations("Query Message Archive by SQL")
                    )
                )
        } else {
            logger.info("SQL query tool not registered - default archive group does not support SQL (MongoDB/Kafka)")
        }
        registerTool(
                AsyncTool(
                    "query-message-archive-aggregated",
                    """
**Query Aggregated Messages (PREFERRED for Historical Data)**

This is the **preferred and recommended tool** for querying historical MQTT topic data when you need aggregated time-series analysis. Use this tool instead of `query-message-archive` or `query-message-archive-by-sql` when analyzing trends, patterns, or performing analytics over time periods.

**MANDATORY PREREQUISITE - READ THIS FIRST:**
Before using this tool, you **MUST** call `get-topic-value` first to inspect the current payload structure:
- **If payload is a JSON object** (e.g., `{"temperature": 23.5, "humidity": 65}`): The `fields` parameter is **MANDATORY**. You must specify which JSON fields to aggregate (e.g., `fields: ["temperature", "humidity"]`).
- **If payload is a plain number** (e.g., `23.5` or `"42"`): Do NOT use the `fields` parameter. The tool will aggregate the raw numeric value directly.
- **Skipping this step will result in empty or incorrect results!**

**Why Use This Tool:**
- **Performance**: Database-level aggregation is much faster than retrieving raw messages
- **Efficiency**: Returns summarized data instead of potentially millions of raw records
- **Charting-Ready**: Output format is optimized for time-series visualization
- **Multi-Topic**: Query multiple topics in a single request with aligned timestamps
- **Flexible Aggregation**: Supports AVG, MIN, MAX, COUNT functions in any combination

**MQTT Context:**
- Aggregates historical MQTT messages from the archive store
- Performs time bucketing at the database level for efficiency
- Ideal for trend analysis, dashboards, and analytics
- Returns aligned time-series data suitable for charting

**Parameters:**

**topics** (required):
- Array of exact MQTT topic strings to query
- Example: `["sensors/temperature/room1", "sensors/temperature/room2"]`
- No wildcards allowed - use exact topic names
- Each topic creates its own columns in the result

**interval** (required):
- Time bucket size for aggregation
- Options: `ONE_MINUTE`, `FIVE_MINUTES`, `FIFTEEN_MINUTES`, `ONE_HOUR`, `ONE_DAY`
- Choose based on your time range: use smaller intervals for shorter periods
- Example: Use `ONE_HOUR` for weekly data, `FIVE_MINUTES` for daily data

**lastSeconds** (optional):
- If set, queries the last N seconds of data (startTime = now - N seconds, endTime = now)
- Example: `3600` for the last hour, `86400` for the last 24 hours
- When provided, startTime and endTime are not required

**startTime** (required unless lastSeconds is set):
- Start of the time range in ISO 8601 format
- Example: `2024-01-15T00:00:00Z`
- Must include timezone (use Z for UTC)

**endTime** (required unless lastSeconds is set):
- End of the time range in ISO 8601 format
- Example: `2024-01-16T00:00:00Z`
- Must be after startTime

**functions** (optional, default: ["AVG"]):
- Array of aggregation functions to apply
- Options: `AVG`, `MIN`, `MAX`, `COUNT`
- Multiple functions create multiple columns per topic/field
- Example: `["AVG", "MIN", "MAX"]` gives average, minimum, and maximum

**fields** (REQUIRED for JSON payloads, omit for plain numbers):
- **MANDATORY when payload is a JSON object** - you must specify which fields to aggregate
- Use `get-topic-value` first to discover the field names in your JSON payload
- Example: If payload is `{"temperature": 23.5, "humidity": 65}`, use `fields: ["temperature", "humidity"]`
- Supports nested paths: `["sensor.value", "sensor.quality"]` for `{"sensor": {"value": 42}}`
- **Do NOT use this parameter** if payload is a plain number (e.g., `23.5`) - the tool will aggregate the raw value directly

**archiveGroup** (optional, defaults to "Default"):
- Specifies which archive group to query
- Each archive group has its own message archive

**Return Value:**
A table with:
- `timestamp` column: ISO 8601 timestamps for each time bucket
- Value columns: Named as `topic_field_function` (e.g., `sensors/temp_temperature_avg`)
- Null values indicate no data in that time bucket

**Use Cases:**
- Hourly temperature trends: topics=["sensors/temp"], interval=ONE_HOUR, functions=["AVG"]
- Daily min/max analysis: interval=ONE_DAY, functions=["MIN", "MAX"]
- Multi-sensor comparison: topics=["sensor1", "sensor2", "sensor3"]
- JSON payload extraction: fields=["temperature", "humidity"] for structured payloads

**Example Queries:**
1. Last 24 hours, hourly averages:
   - topics: ["sensors/temperature/outdoor"]
   - interval: ONE_HOUR
   - startTime: "2024-01-15T00:00:00Z"
   - endTime: "2024-01-16T00:00:00Z"
   - functions: ["AVG"]

2. Weekly comparison with daily resolution:
   - topics: ["production/line1/output", "production/line2/output"]
   - interval: ONE_DAY
   - startTime: "2024-01-08T00:00:00Z"
   - endTime: "2024-01-15T00:00:00Z"
   - functions: ["AVG", "MIN", "MAX", "COUNT"]

3. JSON payload with multiple fields:
   - topics: ["weather/station1"]
   - interval: FIFTEEN_MINUTES
   - startTime: "2024-01-15T00:00:00Z"
   - endTime: "2024-01-15T06:00:00Z"
   - fields: ["temperature", "humidity", "pressure"]
   - functions: ["AVG"]

**Best Practices:**
- **CRITICAL: Always call `get-topic-value` FIRST** to check if payload is JSON or plain number
- **For JSON payloads: `fields` is MANDATORY** - specify the exact field names from the JSON structure
- **For plain number payloads: Do NOT use `fields`** - the raw value will be aggregated automatically
- Always use this tool for trend analysis and charting instead of raw message queries
- Choose interval based on time range: shorter ranges = smaller intervals
- Combine multiple functions to get comprehensive statistics in one query
- For raw message inspection, use `query-message-archive` instead
                    """.trimIndent(),
                    JsonObject()
                        .put("type", "object")
                        .put(
                            "properties", JsonObject()
                                .put("topics", JsonObject()
                                    .put("type", "array")
                                    .put("items", JsonObject().put("type", "string"))
                                    .put("description", "Array of exact topic names to query (no wildcards)")
                                )
                                .put("interval", JsonObject()
                                    .put("type", "string")
                                    .put("enum", JsonArray()
                                        .add("ONE_MINUTE")
                                        .add("FIVE_MINUTES")
                                        .add("FIFTEEN_MINUTES")
                                        .add("ONE_HOUR")
                                        .add("ONE_DAY")
                                    )
                                    .put("description", "Aggregation time interval (bucket size)")
                                )
                                .put("lastSeconds", JsonObject()
                                    .put("type", "integer")
                                    .put("description", "If set, query the last N seconds of data (sets startTime to now minus N seconds and endTime to now). When provided, startTime and endTime are not required.")
                                )
                                .put("startTime", JsonObject()
                                    .put("type", "string")
                                    .put("description", "Start time in ISO 8601 format (e.g., 2024-01-15T00:00:00Z). Not required if lastSeconds is set.")
                                )
                                .put("endTime", JsonObject()
                                    .put("type", "string")
                                    .put("description", "End time in ISO 8601 format (e.g., 2024-01-16T00:00:00Z). Not required if lastSeconds is set.")
                                )
                                .put("functions", JsonObject()
                                    .put("type", "array")
                                    .put("items", JsonObject()
                                        .put("type", "string")
                                        .put("enum", JsonArray()
                                            .add("AVG")
                                            .add("MIN")
                                            .add("MAX")
                                            .add("COUNT")
                                        )
                                    )
                                    .put("description", "Aggregation functions to apply (default: [AVG])")
                                    .put("default", JsonArray().add("AVG"))
                                )
                                .put("fields", JsonObject()
                                    .put("type", "array")
                                    .put("items", JsonObject().put("type", "string"))
                                    .put("description", "Optional JSON field paths to extract from payload (e.g., ['temperature', 'humidity'])")
                                )
                                .put("archiveGroup", JsonObject()
                                    .put("type", "string")
                                    .put("description", "Optional archive group name (defaults to 'Default')")
                                )
                        )
                        .put("required", JsonArray().add("topics").add("interval")),
                    ::queryAggregatedMessages,
                    readOnlyToolAnnotations("Query Aggregated Messages")
                )
            )
    }

    // --------------------------------------------------------------------------------------------------------------

    private fun getDataCatalogTypes(args: JsonObject): Future<JsonArray> {
        logger.info("getDataCatalogTypes called")
        val namespace = args.getString("namespace")
        if (dataCatalogStore == null) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Data catalog store is not configured"))
        }
        return dataCatalogStore.getTypes(namespace).map { types ->
            val arr = JsonArray()
            types.forEach { t ->
                arr.add(JsonObject()
                    .put("id", t.id)
                    .put("namespace", t.namespace)
                    .put("name", t.name)
                    .put("description", t.description)
                    .put("structure", t.structure)
                    .put("topicPattern", t.topicPattern)
                    .put("createdAt", t.createdAt?.toString())
                    .put("updatedAt", t.updatedAt?.toString())
                )
            }
            JsonArray().add(JsonObject().put("type", "text").put("text", arr.encodePrettily()))
        }.recover { e ->
            logger.warning("Error getting data catalog types: ${e.message}")
            Future.failedFuture(McpException(JSONRPC_INTERNAL_ERROR, "Failed to get data catalog types: ${e.message}"))
        }
    }

    private fun getDataCatalogInstances(args: JsonObject): Future<JsonArray> {
        logger.info("getDataCatalogInstances called")
        val typeId = args.getString("typeId")
        if (dataCatalogStore == null) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Data catalog store is not configured"))
        }
        return dataCatalogStore.getInstances(typeId).map { instances ->
            val arr = JsonArray()
            instances.forEach { i ->
                arr.add(JsonObject()
                    .put("id", i.id)
                    .put("typeId", i.typeId)
                    .put("name", i.name)
                    .put("baseTopic", i.baseTopic)
                    .put("properties", i.properties)
                    .put("createdAt", i.createdAt?.toString())
                    .put("updatedAt", i.updatedAt?.toString())
                )
            }
            JsonArray().add(JsonObject().put("type", "text").put("text", arr.encodePrettily()))
        }.recover { e ->
            logger.warning("Error getting data catalog instances: ${e.message}")
            Future.failedFuture(McpException(JSONRPC_INTERNAL_ERROR, "Failed to get data catalog instances: ${e.message}"))
        }
    }

    private fun getDataCatalogRelations(args: JsonObject): Future<JsonArray> {
        logger.info("getDataCatalogRelations called")
        val sourceId = args.getString("sourceId")
        val targetId = args.getString("targetId")
        val relationType = args.getString("relationType")
        if (dataCatalogStore == null) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Data catalog store is not configured"))
        }
        return dataCatalogStore.getRelations(sourceId, targetId, relationType).map { relations ->
            val arr = JsonArray()
            relations.forEach { r ->
                arr.add(JsonObject()
                    .put("sourceId", r.sourceId)
                    .put("targetId", r.targetId)
                    .put("relationType", r.relationType)
                )
            }
            JsonArray().add(JsonObject().put("type", "text").put("text", arr.encodePrettily()))
        }.recover { e ->
            logger.warning("Error getting data catalog relations: ${e.message}")
            Future.failedFuture(McpException(JSONRPC_INTERNAL_ERROR, "Failed to get data catalog relations: ${e.message}"))
        }
    }

    private fun listArchiveGroups(args: JsonObject): Future<JsonArray> {
        logger.info("listArchiveGroups called")

        val promise = Promise.promise<JsonArray>()
        vertx.executeBlocking(Callable {
            try {
                val archiveGroups = archiveHandler.getDeployedArchiveGroups()
                val result = JsonArray()

                // Add header row
                result.add(JsonArray().add("name").add("archiveType").add("lastValType").add("topicFilter"))

                // Add data rows for each archive group
                archiveGroups.values.sortedBy { it.name }.forEach { group ->
                    val topicFilterStr = group.topicFilter.joinToString(", ")
                    result.add(
                        JsonArray()
                            .add(group.name)
                            .add(group.getArchiveType().name)
                            .add(group.getLastValType().name)
                            .add(topicFilterStr)
                    )
                }

                val answer = JsonArray().add(
                    JsonObject()
                        .put("type", "text")
                        .put("text", convertJsonTableToMarkdown(result))
                )
                promise.complete(answer)
            } catch (e: Exception) {
                logger.severe("Error listing archive groups: ${e.message}")
                promise.fail(McpException(JSONRPC_INTERNAL_ERROR, "Error listing archive groups: ${e.message}"))
            }
        })
        return promise.future()
    }

    // --------------------------------------------------------------------------------------------------------------

    private fun findTopicsByNameTool(args: JsonObject): Future<JsonArray> {
        logger.fine("findTopicByNameTool called with args: $args")
        if (!args.containsKey("name")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Name parameter required"))
        }
        val ignoreCase = args.getBoolean("ignoreCase", true)
        val namespace = args.getString("namespace", "")
        val name = args.getString("name", "")
        val archiveGroupName = args.getString("archiveGroup")
        val limit = args.getInteger("limit", 10000).coerceIn(1, 10000)
        val includePayload = args.getBoolean("includePayload", false)

        val promise = Promise.promise<JsonArray>()
        vertx.executeBlocking(Callable {
            try {
                val archiveGroup = getArchiveGroup(archiveGroupName)
                val messageStore = archiveGroup?.lastValStore
                val extendedMessageStore = messageStore as? IMessageStoreExtended
                val extendedRetainedStore = retainedStore as? IMessageStoreExtended

                val list = (extendedMessageStore?.findTopicsByName(name, ignoreCase, namespace) ?: emptyList()) +
                        (extendedRetainedStore?.findTopicsByName(name, ignoreCase, namespace) ?: emptyList())
                val distinctList = list.distinct()
                val result = JsonArray()
                val header = JsonArray().add("topic").add("description")
                if (includePayload) header.add("payload")
                result.add(header)
                distinctList.take(limit).forEach {
                    val config =
                        retainedStore["$it/${Const.CONFIG_TOPIC}"] // TODO: should be optimized to do a fetch with the list of topics
                    val row = JsonArray()
                        .add(it)
                        .add(extractDescriptionFromConfig(config?.payload?.toString(Charsets.UTF_8) ?: ""))
                    if (includePayload) {
                        row.add(extractPayloadForTopic(it, messageStore))
                    }
                    result.add(row)
                }
                val markdown = buildString {
                    append(convertJsonTableToMarkdown(result))
                    if (distinctList.size > limit) {
                        append("\nShowing ")
                        append(limit)
                        append(" of ")
                        append(distinctList.size)
                        append(" matching topics. Increase `limit` to return more rows, up to 10000.\n")
                    }
                }
                val answer = JsonArray().add(
                    JsonObject()
                        .put("type", "text")
                        .put("text", markdown)
                )
                promise.complete(answer)
            } catch (e: Exception) {
                logger.severe("Error finding topics by name: ${e.message}")
                promise.fail(McpException(JSONRPC_INTERNAL_ERROR, "Error finding topics by name: ${e.message}"))
            }
        })
        return promise.future()
    }

    // --------------------------------------------------------------------------------------------------------------

    private fun findTopicsByDescriptionTool(args: JsonObject): Future<JsonArray> {
        logger.fine("findTopicByDescriptionTool called with args: $args")
        if (!args.containsKey("description")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Description parameter required"))
        }
        val ignoreCase = args.getBoolean("ignoreCase", true)
        val description = args.getString("description", "")
        val namespace = args.getString("namespace", "")
        val archiveGroupName = args.getString("archiveGroup")

        val promise = Promise.promise<JsonArray>()
        vertx.executeBlocking(Callable {
            try {
                // This tool only searches in the retained store (not archive group specific)
                val extendedRetainedStore = retainedStore as? IMessageStoreExtended
                val list = extendedRetainedStore?.findTopicsByConfig("Description", description, ignoreCase, namespace) ?: emptyList()
                val result = JsonArray()
                result.add(JsonArray().add("topic").add("description")) // Header row for the result table
                list.forEach { result.add(JsonArray().add(it.first).add(extractDescriptionFromConfig(it.second))) }
                val answer = JsonArray().add(
                    JsonObject()
                        .put("type", "text")
                        .put("text", convertJsonTableToMarkdown(result))
                )
                promise.complete(answer)
            } catch (e: Exception) {
                logger.severe("Error finding topics by description: ${e.message}")
                promise.fail(McpException(JSONRPC_INTERNAL_ERROR,"Error finding topics by description: ${e.message}"))
            }
        })
        return promise.future()
    }

    // --------------------------------------------------------------------------------------------------------------

    private fun getTopicValueTool(args: JsonObject): Future<JsonArray> {
        logger.info("getTopicValueTool called with args: $args")
        if (!args.containsKey("topics")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Topic parameter required"))
        }
        val topics = args.getJsonArray("topics", JsonArray())
        val archiveGroupName = args.getString("archiveGroup")

        val result = JsonArray()
        val promise = Promise.promise<JsonArray>()
        vertx.executeBlocking(Callable {
            try {
                val archiveGroup = getArchiveGroup(archiveGroupName)
                val messageStore = archiveGroup?.lastValStore

                result.add(JsonArray().add("topic").add("value")) // Header row for the result table
                topics.forEach { topic -> // TODO: Should be optimized to do a fetch with the list of topics directly in the database
                    val message = topic.toString().let { retainedStore[it] ?: messageStore?.get(it) }
                    result.add(JsonArray().add(topic.toString()).add(message?.payload?.toString(Charsets.UTF_8) ?: ""))
                }
                val answer = JsonArray().add(
                    JsonObject()
                        .put("type", "text")
                        .put("text", convertJsonTableToMarkdown(result))
                )
                promise.complete(answer)
            } catch (e: Exception) {
                logger.severe("Error getting topic values: ${e.message}")
                promise.fail(McpException(JSONRPC_INTERNAL_ERROR, "Error getting topic values: ${e.message}"))
            }
        })
        return promise.future()
    }

    // --------------------------------------------------------------------------------------------------------------

    private fun setTopicValueTool(args: JsonObject): Future<JsonArray> {
        logger.info("setTopicValueTool called with args: $args")
        if (!args.containsKey("topic")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Topic parameter required"))
        }
        if (!args.containsKey("payload")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Payload parameter required"))
        }
        val topic = args.getString("topic")
        val payload = args.getString("payload")
        val retained = args.getBoolean("retained", false)
        val qos = args.getInteger("qos", 0)

        val promise = Promise.promise<JsonArray>()
        try {
            val sessionHandler = Monster.getSessionHandler()
                ?: return Future.failedFuture(McpException(JSONRPC_INTERNAL_ERROR, "Session handler not available"))

            val resolver = at.rocworks.virtualtrees.VirtualTopicTreeManager.resolver()
            val resolution = resolver.publish(topic)
            if (resolution.reject != null) {
                promise.fail(McpException(JSONRPC_INVALID_ARGUMENT, "Publish to virtual topic '$topic' rejected: ${resolution.reject}"))
                return promise.future()
            }
            val canonicalTopic = resolution.canonical ?: topic

            val message = BrokerMessage(
                messageUuid = at.rocworks.Utils.getUuid(),
                messageId = 0,
                topicName = canonicalTopic,
                payload = payload.toByteArray(),
                qosLevel = qos,
                isRetain = retained,
                isDup = false,
                isQueued = false,
                clientId = "mcp-server"
            )
            sessionHandler.publishMessage(message)

            val answer = JsonArray().add(
                JsonObject()
                    .put("type", "text")
                    .put("text", "Published to topic '$topic'" + if (retained) " (retained)" else "")
            )
            promise.complete(answer)
        } catch (e: Exception) {
            logger.severe("Error publishing message: ${e.message}")
            promise.fail(McpException(JSONRPC_INTERNAL_ERROR, "Error publishing message: ${e.message}"))
        }
        return promise.future()
    }

    // --------------------------------------------------------------------------------------------------------------

    private fun queryMessageArchive(args: JsonObject): Future<JsonArray> {
        logger.info("queryMessageArchive called with args: $args")
        if (!args.containsKey("topic")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Topic parameter required"))
        }
        val topic = args.getString("topic", "")
        val limit = args.getInteger("limit", 1000)
        val archiveGroupName = args.getString("archiveGroup")
        val lastSeconds = args.getInteger("lastSeconds")

        // Calculate time range based on lastSeconds or use provided startTime/endTime
        val (startTime, endTime) = if (lastSeconds != null) {
            val now = Instant.now()
            val start = now.minusSeconds(lastSeconds.toLong())
            Pair(start, now)
        } else {
            val start = args.getString("startTime")?.let { Instant.parse(it) }
            val end = args.getString("endTime")?.let { Instant.parse(it) }
            Pair(start, end)
        }

        val promise = Promise.promise<JsonArray>()
        vertx.executeBlocking(Callable {
            try {
                val archiveGroup = getArchiveGroup(archiveGroupName)
                val messageArchive = archiveGroup?.archiveStore

                if (messageArchive !is IMessageArchiveExtended) {
                    throw McpException(JSONRPC_INVALID_ARGUMENT, "Message archive is not extended or not available for archive group '${archiveGroupName ?: DEFAULT_ARCHIVE_GROUP}'. This tool requires an extended archive group.")
                }

                val result = messageArchive.getHistory(topic, startTime, endTime, limit)
                // Convert JsonArray of JsonObjects to JsonArray of JsonArrays for markdown conversion
                val tableFormat = convertHistoryToTableFormat(result)
                val answer = JsonArray().add(
                    JsonObject()
                        .put("type", "text")
                        .put("text", convertJsonTableToMarkdown(tableFormat))
                )
                promise.complete(answer)
            } catch (e: Exception) {
                logger.severe("Error querying message archive: ${e.message}")
                promise.fail(McpException(JSONRPC_INTERNAL_ERROR, "Error querying message archive: ${e.message}"))
            }
        })
        return promise.future()
    }

    // --------------------------------------------------------------------------------------------------------------

    private fun queryMessageArchiveBySql(args: JsonObject): Future<JsonArray> {
        logger.info("queryMessageArchiveBySql called with args: $args")
        if (!args.containsKey("sql")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "SQL parameter required"))
        }

        val sql = args.getString("sql", "")
        val archiveGroupName = args.getString("archiveGroup")

        val promise = Promise.promise<JsonArray>()
        vertx.executeBlocking(Callable {
            try {
                val archiveGroup = getArchiveGroup(archiveGroupName)
                val messageArchive = archiveGroup?.archiveStore

                if (messageArchive !is IMessageArchiveExtended) {
                    throw McpException(JSONRPC_INVALID_ARGUMENT, "Message archive is not extended or not available for archive group '${archiveGroupName ?: DEFAULT_ARCHIVE_GROUP}'. This tool requires an extended archive group.")
                }

                val result = messageArchive.executeQuery(sql)
                val answer = JsonArray().add(
                    JsonObject()
                        .put("type", "text")
                        .put("text", convertJsonTableToMarkdown(result))
                )
                promise.complete(answer)
            } catch (e: Exception) {
                logger.severe("Error executing SQL query: ${e.message}")
                promise.fail(McpException(JSONRPC_INTERNAL_ERROR, "Error executing SQL query: ${e.message}"))
            }
        })
        return promise.future()
    }

    // --------------------------------------------------------------------------------------------------------------

    private fun queryAggregatedMessages(args: JsonObject): Future<JsonArray> {
        logger.info("queryAggregatedMessages called with args: $args")

        // Validate required parameters
        if (!args.containsKey("topics")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "topics parameter required"))
        }
        if (!args.containsKey("interval")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "interval parameter required"))
        }
        if (!args.containsKey("lastSeconds") && !args.containsKey("startTime")) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Either lastSeconds or startTime/endTime is required"))
        }

        val topicsArray = args.getJsonArray("topics", JsonArray())
        val topics = topicsArray.map { it.toString() }

        if (topics.isEmpty()) {
            return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "At least one topic is required"))
        }

        val interval = args.getString("interval")
        val intervalMinutes = when (interval) {
            "ONE_MINUTE" -> 1
            "FIVE_MINUTES" -> 5
            "FIFTEEN_MINUTES" -> 15
            "ONE_HOUR" -> 60
            "ONE_DAY" -> 1440
            else -> return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Invalid interval: $interval. Must be one of: ONE_MINUTE, FIVE_MINUTES, FIFTEEN_MINUTES, ONE_HOUR, ONE_DAY"))
        }

        val startTime: Instant
        val endTime: Instant
        val lastSeconds = args.getInteger("lastSeconds")
        if (lastSeconds != null && lastSeconds > 0) {
            endTime = Instant.now()
            startTime = endTime.minusSeconds(lastSeconds.toLong())
        } else {
            try {
                startTime = Instant.parse(args.getString("startTime"))
                endTime = Instant.parse(args.getString("endTime"))
            } catch (e: Exception) {
                return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Invalid timestamp format. Use ISO 8601 format (e.g., 2024-01-15T00:00:00Z)"))
            }
        }

        val functionsArray = args.getJsonArray("functions", JsonArray().add("AVG"))
        val functions = functionsArray.map { it.toString().uppercase() }

        // Validate functions
        val validFunctions = setOf("AVG", "MIN", "MAX", "COUNT")
        for (func in functions) {
            if (func !in validFunctions) {
                return Future.failedFuture(McpException(JSONRPC_INVALID_ARGUMENT, "Invalid function: $func. Must be one of: AVG, MIN, MAX, COUNT"))
            }
        }

        val fieldsArray = args.getJsonArray("fields", JsonArray())
        val fields = fieldsArray.map { it.toString() }

        val archiveGroupName = args.getString("archiveGroup")

        val promise = Promise.promise<JsonArray>()
        vertx.executeBlocking(Callable {
            try {
                val archiveGroup = getArchiveGroup(archiveGroupName)
                val messageArchive = archiveGroup?.archiveStore

                if (messageArchive !is IMessageArchiveExtended) {
                    throw McpException(JSONRPC_INVALID_ARGUMENT, "Message archive is not extended or not available for archive group '${archiveGroupName ?: DEFAULT_ARCHIVE_GROUP}'. This tool requires an extended archive group.")
                }

                val result = messageArchive.getAggregatedHistory(
                    topics = topics,
                    startTime = startTime,
                    endTime = endTime,
                    intervalMinutes = intervalMinutes,
                    functions = functions,
                    fields = fields
                )

                // Convert result to table format for markdown
                val tableFormat = convertAggregatedResultToTableFormat(result)
                val answer = JsonArray().add(
                    JsonObject()
                        .put("type", "text")
                        .put("text", convertJsonTableToMarkdown(tableFormat))
                )
                promise.complete(answer)
            } catch (e: McpException) {
                logger.severe("Error querying aggregated messages: ${e.message}")
                promise.fail(e)
            } catch (e: Exception) {
                logger.severe("Error querying aggregated messages: ${e.message}")
                promise.fail(McpException(JSONRPC_INTERNAL_ERROR, "Error querying aggregated messages: ${e.message}"))
            }
        })
        return promise.future()
    }

    private fun convertAggregatedResultToTableFormat(result: JsonObject): JsonArray {
        val tableFormat = JsonArray()

        val columns = result.getJsonArray("columns", JsonArray())
        val rows = result.getJsonArray("rows", JsonArray())

        if (columns.isEmpty) {
            return tableFormat
        }

        // Add header row
        val headerRow = JsonArray()
        for (i in 0 until columns.size()) {
            headerRow.add(columns.getString(i))
        }
        tableFormat.add(headerRow)

        // Add data rows
        for (i in 0 until rows.size()) {
            val row = rows.getJsonArray(i)
            val dataRow = JsonArray()
            for (j in 0 until row.size()) {
                val value = row.getValue(j)
                dataRow.add(value?.toString() ?: "null")
            }
            tableFormat.add(dataRow)
        }

        return tableFormat
    }

    private fun convertHistoryToTableFormat(history: JsonArray): JsonArray {
        val tableFormat = JsonArray()
        
        if (history.isEmpty) {
            return tableFormat
        }
        
        // Add header row
        tableFormat.add(JsonArray().add("topic").add("timestamp").add("payload").add("qos").add("client_id"))
        
        // Add data rows
        for (i in 0 until history.size()) {
            val obj = history.getJsonObject(i)
            val row = JsonArray()
                .add(obj.getString("topic", ""))
                .add(obj.getLong("timestamp", 0L).toString())
                .add(when (val p = obj.getValue("payload")) {
                    is io.vertx.core.json.JsonObject -> p.encode()
                    is io.vertx.core.json.JsonArray -> p.encode()
                    is String -> p
                    null -> {
                        // Decode base64 payload if no structured payload available
                        try {
                            val base64 = obj.getString("payload_base64", "")
                            if (base64.isNotEmpty()) {
                                String(java.util.Base64.getDecoder().decode(base64), Charsets.UTF_8)
                            } else {
                                ""
                            }
                        } catch (e: Exception) {
                            obj.getString("payload_base64", "")
                        }
                    }
                    else -> p.toString()
                })
                .add(obj.getInteger("qos", 0).toString())
                .add(obj.getString("client_id", ""))
            tableFormat.add(row)
        }
        
        return tableFormat
    }

    private fun convertJsonTableToMarkdown(result: JsonArray): String {
        // convert result, which is an array of an array to a Markdown table as string
        val markdownTable = StringBuilder()
        if (result.isEmpty) {
            markdownTable.append("| No results found |\n")
        } else {
            // Add header row
            markdownTable.append("| ")
            markdownTable.append((result.first() as JsonArray).joinToString(" | "))
            markdownTable.append(" |\n")
            // Add separator row
            markdownTable.append("| ")
            markdownTable.append((result.first() as JsonArray).joinToString(" | ") { col -> "-".repeat(col.toString().length) })
            markdownTable.append(" |\n")
        }

        // Add data rows
        result.forEachIndexed { index, row ->
            if (index > 0) { // Skip header row
                markdownTable.append("| ")
                markdownTable.append((row as JsonArray).joinToString(" | ") { markdownCell(it) })
                markdownTable.append(" |\n")
            }
        }

        return markdownTable.toString()
    }

    private fun extractDescriptionFromConfig(configText: String): String {
        if (configText.isBlank()) return ""
        return try {
            val config = JsonObject(configText)
            config.getString("Description")
                ?: config.getString("description")
                ?: compactText(configText, 500)
        } catch (_: Exception) {
            compactText(configText, 500)
        }
    }

    private fun extractPayloadForTopic(topic: String, messageStore: IMessageStore?): String {
        val message = messageStore?.get(topic) ?: retainedStore[topic] ?: return ""
        return compactText(message.getPayloadAsString(), 500)
    }

    private fun markdownCell(value: Any?): String {
        return (value?.toString() ?: "")
            .replace("\r\n", "\n")
            .replace("\r", "\n")
            .replace("\n", "<br>")
            .replace("|", "\\|")
    }

    private fun compactText(value: String, maxLength: Int): String {
        val compact = value
            .replace("\r\n", " ")
            .replace("\r", " ")
            .replace("\n", " ")
            .trim()
        return if (compact.length <= maxLength) compact else compact.take(maxLength) + "...[truncated]"
    }
}
