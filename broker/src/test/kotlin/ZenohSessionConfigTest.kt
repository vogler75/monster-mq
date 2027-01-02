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
    fun `the queues of Zenoh are larger unless they are set or only new messages count`() {
        fun size(settings: JsonObject) = ZenohSessionConfig(settings).create().getJson("transport/link/tx/queue/size/data")
        assertEquals("16", size(client()))
        assertEquals("2", size(client().put("Publish", JsonObject().put("CongestionControl", "drop"))))
        assertEquals("4", size(client().put("Config", JsonObject("""{"transport": {"link": {"tx": {"queue": {"size": {"data": 4}}}}}}"""))))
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

    @Test
    fun `secrets are hidden in every form in which Zenoh prints them`() {
        // Zenoh sorts the parameters of an endpoint, drops empty ones and accepts metadata before them
        listOf(
            "tls/h:1;a_key=s3cret;b=2" to "tls/h:1;a_key=s3cret;b=2",
            "tls/h:1#verify_name_on_connect=false;connect_private_key_base64=s3cret" to "tls/h:1#connect_private_key_base64=s3cret;verify_name_on_connect=false",
            "tls/h:1#listen_private_key_base64=s3cret;;" to "tls/h:1#listen_private_key_base64=s3cret",
            "tls/h:1?prio=1#b=2;a_key=s3cret" to "tls/h:1?prio=1#a_key=s3cret;b=2",
            "tls/h:1#my_key=s3cret with, s3cret" to "tls/h:1#my_key=s3cret with, s3cret",
        ).forEach { (endpoint, printed) ->
            val connect = ZenohSessionConfig(client(endpoint))
            assertEquals(listOf("tls/h:1"), connect.endpointNames)
            assertEquals("Unable to connect to any of [tls/h:1#***, tcp/x:1]!", connect.reason(Exception("Unable to connect to any of [$printed, tcp/x:1]!")))
            val listen = ZenohSessionConfig(client().put("Config", JsonObject().put("listen", JsonObject().put("endpoints", JsonArray().add(endpoint)))))
            assertEquals("Can not open \"tls/h:1#***\"", listen.reason(Exception("Can not open \"$printed\"")))
        }

        // The user and password in one text, as in the configuration of other systems
        val error = error(client().put("Config", JsonObject("""{"transport": {"auth": {"usrpwd": "admin:s3cret"}}}""")))
        assertFalse(error, error.contains("s3cret"))

        // Zenoh prints text with a quote in the escaped form
        val quoted = ZenohSessionConfig(client().put("User", "u").put("Password", "s3\"cr\\et"))
        assertEquals("invalid value: string \"***\"", quoted.reason(Exception("invalid value: string \"s3\\\"cr\\\\et\"")))
        assertEquals("invalid value: ***", quoted.reason(Exception("invalid value: s3\"cr\\et")))
        // A brace starts a dump of the configuration, but not inside of the password
        assertEquals("wrong: ***", ZenohSessionConfig(client().put("User", "u").put("Password", "s3{cret")).reason(Exception("wrong: s3{cret")))
    }

    @Test
    fun `a client waits longer for a slow link than its router`() {
        fun waits(settings: JsonObject) = ZenohSessionConfig(settings).let { config ->
            listOf("block/wait_before_close", "drop/wait_before_drop").map {
                config.create().getJson("transport/link/tx/queue/congestion_control/$it")
            } + config.maxBlockMs.toString()
        }
        val block = JsonObject("""{"transport": {"link": {"tx": {"queue": {"congestion_control": {"block": {"wait_before_close": 7000000}}}}}}}""")
        // The values of a peer are the defaults of Zenoh
        assertEquals(listOf("5000000", "1000", "5000"), waits(JsonObject()))
        assertEquals(listOf("7000000", "1000", "7000"), waits(JsonObject().put("Config", block)))
        assertEquals(listOf("15000000", "15000000", "15000"), waits(client()))
        assertEquals(listOf("7000000", "7000000", "7000"), waits(client().put("Config", block)))
        // Who chooses DROP prefers current messages to complete ones
        assertEquals(listOf("15000000", "1000", "15000"), waits(client().put("Publish", JsonObject().put("CongestionControl", "drop"))))
    }

    @Test
    fun `a peer with a login but without a list of users refuses connections`() {
        fun refuses(mode: String, login: JsonObject, user: String? = "u") = ZenohSessionConfig(client().put("Mode", mode)
            .put("User", user).put("Password", user).put("Config", JsonObject().put("transport", JsonObject().put("auth", JsonObject().put("usrpwd", login)))))
            .refusesConnections

        assertTrue(refuses("peer", JsonObject()))
        assertTrue(refuses("peer", JsonObject().put("user", "u").put("password", "p"), user = null))
        assertFalse(refuses("peer", JsonObject().put("dictionary_file", "/users.txt")))
        assertFalse(refuses("peer", JsonObject(), user = null))
        // Nobody connects to a client
        assertFalse(refuses("client", JsonObject()))
        assertFalse(ZenohSessionConfig(JsonObject()).refusesConnections)
    }
}
