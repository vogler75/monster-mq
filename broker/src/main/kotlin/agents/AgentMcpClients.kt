package at.rocworks.agents

import at.rocworks.Utils
import at.rocworks.extensions.McpAgentCredentials
import at.rocworks.stores.DeviceConfig
import at.rocworks.stores.IDeviceConfigStore
import dev.langchain4j.mcp.client.DefaultMcpClient
import dev.langchain4j.mcp.client.McpClient
import dev.langchain4j.mcp.client.transport.http.StreamableHttpMcpTransport
import io.vertx.core.Future
import io.vertx.core.Vertx
import java.util.concurrent.Callable
import java.util.concurrent.TimeUnit
import java.util.function.Supplier

/** Resolve server configs asynchronously, then do blocking MCP handshakes on a worker. */
internal object AgentMcpClients {
    private val logger = Utils.getLogger(AgentMcpClients::class.java)

    fun start(
        vertx: Vertx,
        store: IDeviceConfigStore?,
        serverNames: List<String>,
        internalPort: Int?,
        agentName: String,
        credentials: McpAgentCredentials = McpAgentCredentials.local
    ): Future<List<McpClient>> {
        val lookups = if (store == null) emptyList() else serverNames.map { name -> lookup(vertx, store, name) }
        return Future.all(lookups).compose {
            val external = lookups.mapNotNull { it.result() }
            if (internalPort == null && external.isEmpty()) return@compose Future.succeededFuture(emptyList())
            vertx.executeBlocking(Callable {
                buildList {
                    if (internalPort != null) {
                        val headers = credentials.headersFor(agentName)
                        connect("monstermq", "http://127.0.0.1:$internalPort/mcp") {
                            followRedirects(false)
                            customHeaders(Supplier { headers() })
                        }?.let(::add)
                    }
                    for ((name, config) in external) {
                        if (config.usesStreamableHttp()) {
                            connect(name, config.url)?.let(::add)
                        } else {
                            logger.warning("MCP server '$name' has unsupported transport '${config.transport}'; use http (Streamable HTTP)")
                        }
                    }
                }
            }, false)
        }
    }

    private fun lookup(vertx: Vertx, store: IDeviceConfigStore, name: String): Future<Pair<String, McpServerConfig>?> {
        // Some config stores do JDBC/driver work before returning their Future.
        val device = vertx.executeBlocking(Callable { store.getDevice(name) }, false).compose { it }
        return device.timeout(5, TimeUnit.SECONDS).map { config ->
            if (config?.type == DeviceConfig.DEVICE_TYPE_MCP_SERVER) {
                name to McpServerConfig.fromJsonObject(config.config)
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
