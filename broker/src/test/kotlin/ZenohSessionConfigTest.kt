package at.rocworks.bus

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class ZenohSessionConfigTest {
    private fun client(vararg endpoints: String = arrayOf("tcp/127.0.0.1:7447")) =
        JsonObject().put("Mode", "client").put("Connect", JsonArray(endpoints.toList()))

    private fun error(settings: JsonObject): String =
        assertThrows(IllegalArgumentException::class.java) { ZenohSessionConfig(settings).create() }.message!!

    @Test
    fun `invalid settings are rejected`() {
        mapOf(
            JsonObject().put("Mode", "router") to "Zenoh.Mode",
            JsonObject().put("Mode", "client") to "Zenoh.Connect",
            client("router:7447") to "Zenoh.Connect",
            client().put("User", "u") to "Zenoh.Password",
            client().put("Password", "p") to "Zenoh.User",
            client().put("Config", JsonObject().put("mode", "peer")) to "Zenoh.Mode",
            client().put("Config", JsonObject().put("connect", JsonObject().put("endpoints", JsonArray()))) to "Zenoh.Connect",
            client().put("Config", JsonObject().put("nonsense", 1)) to "unknown field `nonsense`"
        ).forEach { (settings, expected) -> error(settings).let { assertTrue("$settings: $it", it.contains(expected)) } }
    }

    @Test
    fun `native settings are merged into the own ones`() {
        val settings = client().put("User", "u").put("Password", "p").put("Config", JsonObject()
            .put("connect", JsonObject().put("timeout_ms", 100))
            .put("transport", JsonObject()
                .put("auth", JsonObject().put("usrpwd", JsonObject().put("password", "other")))
                .put("link", JsonObject().put("tls", JsonObject().put("root_ca_certificate", "/ca.pem")))))
        val config = ZenohSessionConfig(settings).create()
        assertEquals("\"client\"", config.getJson("mode"))
        assertEquals(JsonArray().add("tcp/127.0.0.1:7447"), JsonArray(config.getJson("connect/endpoints")))
        assertEquals("100", config.getJson("connect/timeout_ms"))
        assertEquals("\"u\"", config.getJson("transport/auth/usrpwd/user"))
        assertEquals("\"other\"", config.getJson("transport/auth/usrpwd/password"))
        assertEquals("\"/ca.pem\"", config.getJson("transport/link/tls/root_ca_certificate"))
    }

    @Test
    fun `errors and endpoint names contain no secrets`() {
        val secret = "s3cret"
        val endpoint = "tls/127.0.0.1:7447#connect_private_key_base64=$secret"
        fun transport(key: String, value: Any) = JsonObject().put("transport", JsonObject().put("auth", JsonObject().put(key, value)))
        listOf(
            client().put("User", "u").put("Password", secret).put("Config", transport("usrpwd", secret)),
            client().put("Config", transport("usrpwd", JsonObject().put("password", JsonObject().put("nested", secret)))),
            client().put("Config", transport("pubkey", secret)),
            // Zenoh reports an incomplete login with a dump of the whole configuration
            client(endpoint).put("Config", transport("usrpwd", JsonObject().put("user", "u")))
        ).forEachIndexed { index, settings ->
            val error = error(settings)
            assertFalse(error, error.contains(secret))
            if (index == 3) assertEquals("Invalid Zenoh configuration: Invalid configuration:", error)
        }

        val config = ZenohSessionConfig(client(endpoint))
        assertEquals(listOf("tls/127.0.0.1:7447"), config.endpointNames)
        assertEquals("Unable to connect to any of [tls/127.0.0.1:7447#***]!",
            config.reason(Exception("Unable to connect to any of [$endpoint]!  at /home/x/orchestrator.rs:386.")))
    }
}
