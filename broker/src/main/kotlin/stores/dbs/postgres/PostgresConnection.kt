package at.rocworks.stores.postgres

import at.rocworks.stores.DatabaseConnection
import org.postgresql.PGStatement
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.util.logging.Logger

/** The connection of a store of this package to the database of a dialect */
abstract class PostgresConnection(
    logger: Logger,
    url: String,
    username: String,
    password: String,
    private val dialect: PostgresDialect
) : DatabaseConnection(logger, dialect.connectionUrl(url), username, password) {
    override fun isUsable(connection: Connection): Boolean = dialect.isUsable(connection)
}

/**
 * The plan that PostgreSQL keeps for a prepared statement can be from when the queue was short or empty. In a
 * long queue it then compares every message of the client with a whole list, or reads the whole table. That
 * takes milliseconds for each fetch and seconds for a deletion, and all other reads and writes wait.
 */
internal fun planForEachExecution(statement: PreparedStatement) {
    statement.unwrap(PGStatement::class.java).prepareThreshold = 0
}

/**
 * Run a write that selects its rows with a last parameter LIMIT until there are none left.
 * PostgreSQL has no limit for one write, but MonsterDB accepts 16 MiB and 100,000 rows per
 * commit, and an update counts with the whole row. Commits each part and returns the number of rows.
 */
internal fun writeInParts(connection: Connection, dialect: PostgresDialect, sql: String, vararg parameters: String): Int {
    var limit = 20_000
    var total = 0
    while (true) {
        try {
            val count = dialect.transaction(connection) {
                connection.prepareStatement(sql).use { ps ->
                    planForEachExecution(ps)
                    parameters.forEachIndexed { i, value -> ps.setString(i + 1, value) }
                    ps.setInt(parameters.size + 1, limit)
                    ps.executeUpdate()
                }.also { connection.commit() }
            }
            total += count
            if (count < limit) return total
        } catch (e: SQLException) {
            if (e.sqlState != WRITE_TOO_LARGE || limit == 1) throw e
            connection.rollback()
            limit = (limit + 3) / 4
        }
    }
}

internal const val WRITE_TOO_LARGE = "54000" // SQLSTATE program_limit_exceeded
