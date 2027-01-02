package at.rocworks.bus

import io.vertx.core.json.Json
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
    val endpointNames: List<String> = endpoints.map { it.split('?', '#', ';').first() }

    /** After this time, Zenoh gives up a message that must not be dropped, and closes the link. */
    val maxBlockMs: Long

    /** Whether the session offers a user and password but knows no users itself, so it refuses every node that connects to it. */
    val refusesConnections: Boolean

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
            json.mergeIn(nested(JsonObject().put("user", user).put("password", password), "transport", "auth", "usrpwd"), true)
        }
        val maxBlockUs = (native.find(*CONGESTION_CONTROL, "block", "wait_before_close") as? Number)?.toLong()
            ?: if (mode == "client") CLIENT_MAX_BLOCK_US else DEFAULT_MAX_BLOCK_US
        maxBlockMs = (maxBlockUs / 1_000).coerceAtLeast(1)
        // With DROP, new messages are more important than complete ones
        val prefersNew = settings.getJsonObject("Publish", JsonObject()).getString("CongestionControl", "").equals("DROP", ignoreCase = true)
        if (mode == "client") {
            // Its router waits up to 5 seconds for a slow node. The client has no other link, so it has to be more patient
            json.mergeIn(nested(maxBlockUs, *CONGESTION_CONTROL, "block", "wait_before_close"), true)
            if (!prefersNew) json.mergeIn(nested(maxBlockUs, *CONGESTION_CONTROL, "drop", "wait_before_drop"), true)
        }
        // A slow link takes nothing for some seconds and then a lot at once
        if (!prefersNew) json.mergeIn(nested(MAX_BATCHES, "transport", "link", "tx", "queue", "size", "data"), true)
        // Otherwise a peer takes connections for half a second before the broker can observe them
        json.mergeIn(nested(false, "open", "return_conditions", "connect_scouted"), true)
        json.mergeIn(native.copy(), true)
        val login = json.find("transport", "auth", "usrpwd") as? JsonObject
        refusesConnections = mode == "peer" && login?.getValue("user") != null && login.getValue("dictionary_file") == null

        secrets = (endpoints.flatMap(::secretParameters) + password + secretsIn(native))
            // Zenoh quotes some values, and some of these texts are quoted again
            .flatMap { text -> generateSequence(text) { Json.encode(it).removeSurrounding("\"") }.take(3) }
            .filter { it.isNotEmpty() }.distinct().sortedByDescending { it.length }
    }

    /** Throws an exception without secrets if Zenoh does not accept the configuration. */
    fun create(): Config = try {
        Config.fromJson(json.encode())
    } catch (error: Exception) {
        throw IllegalArgumentException("Invalid Zenoh configuration: ${reason(error)}")
    }

    /** The message of a Zenoh error without secrets and without the path of the Rust source file. */
    fun reason(error: Throwable): String {
        val message = secrets.fold(error.message.orEmpty()) { text, secret -> text.replace(secret, "***") }
        // Some errors contain the whole configuration
        val firstPart = message.substringBefore('{').substringBefore(" at /").trim()
        // Zenoh prints the parameters of an endpoint in its own order and form
        return ENDPOINT_PARAMETERS.replace(firstPart, "$1#***")
    }

    private fun nested(value: Any, vararg names: String): JsonObject =
        names.dropLast(1).foldRight(JsonObject().put(names.last(), value)) { name, child -> JsonObject().put(name, child) }

    private fun JsonObject.find(vararg names: String): Any? =
        names.fold(this as Any?) { parent, name -> (parent as? JsonObject)?.getValue(name) }

    private fun secretsIn(value: Any?, name: String = ""): List<String> = when (value) {
        // Everything below a secret name is secret
        is JsonObject -> value.flatMap { (key, child) -> secretsIn(child, if (isSecretName(name)) name else key) }
        is JsonArray -> value.flatMap { secretsIn(it, name) }
        null, is Boolean -> emptyList()
        else -> value.toString().let { text -> if (isSecretName(name) || name in LOGIN_NAMES) listOf(text) else secretParameters(text) }
    }

    /** The values of parameters such as connect_private_key_base64, one by one, as Zenoh changes their order. */
    private fun secretParameters(endpoint: String): List<String> = endpoint.split('?', '#', ';')
        .filter { isSecretName(it.substringBefore('=')) }.map { it.substringAfter('=', "") }

    private fun isSecretName(name: String): Boolean = SECRET_NAMES.any { name.contains(it, ignoreCase = true) }

    private companion object {
        val CONGESTION_CONTROL = arrayOf("transport", "link", "tx", "queue", "congestion_control")
        const val DEFAULT_MAX_BLOCK_US = 5_000_000L
        const val CLIENT_MAX_BLOCK_US = 15_000_000L
        // The most that Zenoh allows, with 64 KB for each
        const val MAX_BATCHES = 16
        val PROTOCOLS = setOf("tcp", "udp", "tls", "quic", "ws", "serial", "unixsock-stream", "unixpipe", "vsock")
        val SECRET_NAMES = listOf("password", "secret", "key")
        // Zenoh has objects here. A text is a mistake, but probably with the user and password in it
        val LOGIN_NAMES = setOf("auth", "usrpwd")
        val ENDPOINT_PARAMETERS = Regex("""\b((?:${PROTOCOLS.joinToString("|")})/[^\s"',?#;\]]*)[?#;][^\s"',\]]*""")
    }
}
