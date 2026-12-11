package at.rocworks.extensions

import io.jsonwebtoken.Jwts
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.Date

/** Process-local credentials for agents using the broker's own MCP server; not user JWTs. */
internal class McpAgentCredentials(private val clock: Clock = Clock.systemUTC()) {
    private val key = Jwts.SIG.HS256.key().build()
    private val parser = Jwts.parser().verifyWith(key).requireAudience(AUDIENCE)
        .clock { Date.from(clock.instant()) }.build()

    fun headersFor(agentName: String): () -> Map<String, String> {
        var headers = emptyMap<String, String>()
        var refreshAt = Instant.MIN
        val lock = Any()
        return {
            synchronized(lock) {
                val now = clock.instant()
                if (!now.isBefore(refreshAt)) {
                    val token = Jwts.builder().subject(agentName).audience().add(AUDIENCE).and()
                        .issuedAt(Date.from(now)).expiration(Date.from(now.plus(TTL)))
                        .signWith(key).compact()
                    headers = mapOf("Authorization" to "Bearer $PREFIX$token")
                    refreshAt = now.plus(TTL).minusSeconds(30)
                }
                headers
            }
        }
    }

    fun validate(token: String): String? {
        if (!isAgentToken(token)) return null
        return try {
            parser.parseSignedClaims(token.removePrefix(PREFIX)).payload.subject?.takeIf { it.isNotBlank() }
        } catch (_: Exception) {
            null
        }
    }

    companion object {
        private const val PREFIX = "mmq-agent:"
        private const val AUDIENCE = "monstermq-local-mcp"
        private val TTL = Duration.ofMinutes(5)
        val local = McpAgentCredentials()
        fun isAgentToken(token: String): Boolean = token.startsWith(PREFIX)
    }
}
