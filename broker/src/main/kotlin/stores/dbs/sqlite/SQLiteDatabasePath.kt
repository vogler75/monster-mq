package at.rocworks.stores.sqlite

import at.rocworks.Const
import io.vertx.core.json.JsonObject
import java.io.File

object SQLiteDatabasePath {
    const val SESSION_MEMORY = "file:monstermq-session?mode=memory&cache=shared"
    const val QUEUE_MEMORY = "file:monstermq-queue?mode=memory&cache=shared"

    /** The directory of the database files. The section SQLite is optional. */
    fun directory(config: JsonObject): String =
        config.getJsonObject("SQLite")?.getString("Path") ?: Const.SQLITE_DEFAULT_PATH

    fun isMemory(path: String): Boolean =
        path == ":memory:" || (path.startsWith("file:") && path.contains("mode=memory"))

    fun connectionPath(path: String): String =
        if (isMemory(path)) path else File(path).absolutePath

    fun jdbcUrl(path: String): String = "jdbc:sqlite:${connectionPath(path)}"
}
