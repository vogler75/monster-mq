package at.rocworks.agents

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.time.Instant
import java.util.Base64

internal fun csvText(value: Any?): String = when (value) {
    null -> ""
    is JsonObject -> value.encode()
    is JsonArray -> value.encode()
    else -> value.toString()
}

internal fun csvCell(value: Any?): String {
    val text = csvText(value)
    return if (text.any { it == ',' || it == '"' || it == '\n' || it == '\r' }) {
        "\"${text.replace("\"", "\"\"")}\""
    } else text
}

internal fun historyToCsv(rows: JsonArray): String = buildString {
    append("topic,time,value")
    for (i in 0 until rows.size()) {
        val row = rows.getJsonObject(i) ?: continue
        val ts = row.getValue("timestamp")
        val time = if (ts is Number) Instant.ofEpochMilli(ts.toLong()).toString() else ts
        val value = row.getValue("payload") ?: row.getString("payload_base64")?.let {
            String(Base64.getDecoder().decode(it), Charsets.UTF_8)
        }
        append('\n').append(listOf(row.getValue("topic"), time, value).joinToString(",", transform = ::csvCell))
    }
}
