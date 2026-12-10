package at.rocworks.agents

import at.rocworks.Utils
import at.rocworks.extensions.graphql.JwtService
import at.rocworks.stores.DeviceConfig
import at.rocworks.stores.IDeviceConfigStore
import dev.langchain4j.mcp.client.DefaultMcpClient
import dev.langchain4j.mcp.client.McpClient
import dev.langchain4j.mcp.client.transport.http.StreamableHttpMcpTransport
import io.vertx.core.Future
import io.vertx.core.Vertx
import java.util.concurrent.Callable
import java.util.concurrent.TimeUnit

/** Resolve server configs asynchronously, then do blocking MCP handshakes on a worker. */
internal object AgentMcpClients {
    private val logger = Utils.getLogger(AgentMcpClients::class.java)

    fun start(
        vertx: Vertx,
        store: IDeviceConfigStore?,
        serverNames: List<String>,
        internalPort: Int?,
        agentName: String
    ): Future<List<McpClient>> {
        val lookups = if (store == null) emptyList() else serverNames.map { name -> lookup(vertx, store, name) }
        return Future.all(lookups).compose {
            val external = lookups.mapNotNull { it.result() }
            if (internalPort == null && external.isEmpty()) return@compose Future.succeededFuture(emptyList())
            vertx.executeBlocking(Callable {
                buildList {
                    if (internalPort != null) {
                        connect("monstermq", "http://localhost:$internalPort/mcp") {
                            // Keep the existing internal MCP authentication policy.
                            customHeaders(mapOf("Authorization" to "Bearer ${JwtService.generateToken("agent-$agentName", true)}"))
                        }?.let(::add)
                    }
                    for ((name, url) in external) connect(name, url)?.let(::add)
                }
            }, false)
        }
    }

    private fun lookup(vertx: Vertx, store: IDeviceConfigStore, name: String): Future<Pair<String, String>?> {
        // Some config stores do JDBC/driver work before returning their Future.
        val device = vertx.executeBlocking(Callable { store.getDevice(name) }, false).compose { it }
        return device.timeout(5, TimeUnit.SECONDS).map { config ->
            if (config?.type == DeviceConfig.DEVICE_TYPE_MCP_SERVER) {
                name to McpServerConfig.fromJsonObject(config.config).url
            } else {
                logger.warning("MCP server config not found: $name")
                null
            }
        }.recover { error ->
            logger.warning("Failed to read MCP server config '$name': ${error.message}")
            Future.succeededFuture(null)
        }
    }

    private fun connect(
        name: String,
        url: String,
        configure: StreamableHttpMcpTransport.Builder.() -> Unit = {}
    ): McpClient? {
        try {
            val transport = StreamableHttpMcpTransport.builder().url(url).apply(configure).build()
            try {
                return DefaultMcpClient.builder().key(name).transport(transport).build()
            } catch (e: Exception) {
                runCatching { transport.close() }
                throw e
            }
        } catch (e: Exception) {
            logger.warning("Failed to create MCP client '$name': ${e.message}")
            return null
        }
    }

    fun close(vertx: Vertx, clients: List<McpClient>): Future<Void> {
        if (clients.isEmpty()) return Future.succeededFuture()
        return vertx.executeBlocking(Callable {
            clients.forEach { client ->
                try { client.close() } catch (e: Exception) {
                    logger.warning("Error closing MCP client: ${e.message}")
                }
            }
        }, false).mapEmpty()
    }
}
