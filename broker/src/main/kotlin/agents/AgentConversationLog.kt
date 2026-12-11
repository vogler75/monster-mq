package at.rocworks.agents

import at.rocworks.Utils
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.nio.file.Files
import java.nio.file.Paths
import java.time.Instant
import java.util.logging.FileHandler
import java.util.logging.Formatter
import java.util.logging.LogRecord
import java.util.logging.Logger

/** Owns the rotating file and releases its handler when an agent is redeployed. */
internal class AgentConversationLog private constructor(
    private val agentName: String,
    private val log: Logger,
    private val handler: FileHandler
) : AutoCloseable {
    fun write(block: (StringBuilder) -> Unit) {
        try {
            log.info(buildString { block(this) })
        } catch (e: Exception) {
            logger.warning("Failed to write conversation log for agent $agentName: ${e.message}")
        }
    }

    fun contextSummary(lines: List<String>) = write { sb ->
        sb.append("  CONTEXT:\n")
        sb.append("    timestamp: \"${Instant.now()}\"\n")
        if (lines.isEmpty()) {
            sb.append("    data: \"(no context data configured or returned)\"\n")
        } else {
            sb.append("    data: |\n")
            sb.append(indent(lines.joinToString("\n"), 6)).append('\n')
        }
        sb.append('\n')
    }

    override fun close() {
        log.removeHandler(handler)
        runCatching { handler.close() }
    }

    companion object {
        private val logger = Utils.getLogger(AgentConversationLog::class.java)

        fun open(agentName: String): AgentConversationLog? = try {
            val logDir = Paths.get("log", "agents")
            Files.createDirectories(logDir)
            val pattern = logDir.resolve("$agentName.log").toString()
            val handler = FileHandler(pattern, 10 * 1024 * 1024, 10, true)
            handler.formatter = object : Formatter() {
                override fun format(record: LogRecord) = record.message
            }
            val log = Logger.getAnonymousLogger()
            log.useParentHandlers = false
            log.addHandler(handler)
            logger.info("Conversation logging enabled for agent $agentName: $pattern")
            AgentConversationLog(agentName, log, handler)
        } catch (e: Exception) {
            logger.warning("Failed to open conversation log for agent $agentName: ${e.message}")
            null
        }
    }
}

internal fun indent(text: String, spaces: Int): String {
    val indentStr = " ".repeat(spaces)
    return text.lines().joinToString("\n") { line ->
        if (line.isEmpty()) "" else "$indentStr$line"
    }
}

internal fun formatJsonAsYaml(jsonStr: String, spaces: Int): String {
    return try {
        val json = JsonObject(jsonStr)
        val indentStr = " ".repeat(spaces)
        json.map.entries.joinToString("\n") { (key, value) ->
            val valStr = when (value) {
                is JsonObject -> value.encode()
                is JsonArray -> value.encode()
                else -> value?.toString() ?: "null"
            }
            if (valStr.contains("\n")) {
                "$indentStr$key: |\n" + indent(valStr, spaces + 2)
            } else {
                "$indentStr$key: $valStr"
            }
        }
    } catch (_: Exception) {
        indent(jsonStr, spaces)
    }
}
