package at.rocworks.bus

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.zenoh.Config

/** The part of the Zenoh settings that is passed on to the Zenoh session. */
internal class ZenohSessionConfig(settings: JsonObject) {
    val mode: String = settings.getString("Mode", "peer").lowercase()
    private val endpoints = settings.getJsonArray("Connect")?.map { it.toString() } ?: emptyList()
    private val native = settings.getJsonObject("Config") ?: JsonObject()
    private val json = JsonObject().put("mode", mode)
    private val secrets: List<String>

    /** The endpoints without their parameters, which can contain keys. */
    val endpointNames: List<String> = endpoints.map { it.substringBefore('#') }

    init {
        require(mode in setOf("client", "peer")) { "Zenoh.Mode must be client or peer" }
        endpoints.forEach {
            // Zenoh reports an unknown protocol in the same way as an unreachable address
            require(it.substringBefore('/') in PROTOCOLS) { "Zenoh.Connect contains an endpoint that does not start with one of $PROTOCOLS" }
        }
        if (mode == "client") require(endpoints.isNotEmpty()) { "Zenoh.Connect requires at least one locator in client mode" }
        require(!native.containsKey("mode")) { "Zenoh.Config must not contain mode, use Zenoh.Mode" }
        require((native.getValue("connect") as? JsonObject)?.containsKey("endpoints") != true) {
            "Zenoh.Config must not contain connect.endpoints, use Zenoh.Connect"
        }

        if (endpoints.isNotEmpty()) json.put("connect", JsonObject().put("endpoints", JsonArray(endpoints)))
        val user = settings.getString("User").orEmpty()
        val password = settings.getString("Password").orEmpty()
        require(user.isEmpty() == password.isEmpty()) { "Zenoh.User and Zenoh.Password must be set together" }
        if (user.isNotEmpty()) {
            json.put("transport", JsonObject().put("auth", JsonObject().put("usrpwd", JsonObject().put("user", user).put("password", password))))
        }
        json.mergeIn(native.copy(), true)
        secrets = (endpoints.map { it.substringAfter('#', "") } + password + secretsIn(native)).filter { it.isNotEmpty() }
    }

    /** Throws an exception without secrets if Zenoh does not accept the configuration. */
    fun create(): Config = try {
        Config.fromJson(json.encode())
    } catch (error: Exception) {
        throw IllegalArgumentException("Invalid Zenoh configuration: ${reason(error)}")
    }

    /** The message of a Zenoh error without secrets and without the path of the Rust source file. */
    fun reason(error: Throwable): String {
        // Some errors contain the whole configuration
        val message = error.message.orEmpty().substringBefore('{').substringBefore(" at /").trim()
        return secrets.fold(message) { text, secret -> text.replace(secret, "***") }
    }

    private fun secretsIn(value: Any?, isSecret: Boolean = false): List<String> = when (value) {
        is JsonObject -> value.flatMap { (key, child) ->
            secretsIn(child, isSecret || SECRET_KEYS.any { key.contains(it, ignoreCase = true) })
        }
        is JsonArray -> value.flatMap { secretsIn(it, isSecret) }
        null -> emptyList()
        else -> value.toString().let { text -> if (isSecret) listOf(text) else listOf(text.substringAfter('#', "")) }
    }

    private companion object {
        val PROTOCOLS = setOf("tcp", "udp", "tls", "quic", "ws", "serial", "unixsock-stream", "unixpipe", "vsock")
        val SECRET_KEYS = listOf("password", "secret", "key")
    }
}
