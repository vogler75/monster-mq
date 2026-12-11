package at.rocworks.extensions

import at.rocworks.Const
import at.rocworks.Utils
import at.rocworks.auth.UserManager
import at.rocworks.extensions.graphql.JwtService
import at.rocworks.handlers.ArchiveHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.stores.IMessageStore

import io.vertx.core.*
import io.vertx.core.http.HttpMethod
import io.vertx.core.http.HttpServerOptions
import io.vertx.core.http.HttpServerResponse
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.BodyHandler
import java.util.UUID

/**
 * Streamable HTTP server for MCP (Message Control Protocol) handling.
 */
class McpServer internal constructor(
    private val host: String,
    private val port: Int,
    private val retainedStore: IMessageStore,
    private val archiveHandler: ArchiveHandler,
    private val sessionHandler: SessionHandler,
    private val userManager: UserManager,
    private val dataCatalogStore: at.rocworks.stores.IDataCatalogStore?,
    private val agentCredentials: McpAgentCredentials = McpAgentCredentials.local
) : AbstractVerticle() {
    private val logger = Utils.getLogger(this::class.java)

    class Connection(
        val connectionId: String,
        val response: HttpServerResponse
    )

    private val connections: MutableMap<String, Connection> = mutableMapOf()

    // Companion object for constants
    companion object {
        private const val MCP_PATH = "/mcp"
        private const val LOCAL_AGENT = "mcp.localAgent"
    }

    private var mcpHandler: McpHandler? = null

    override fun start(startPromise: Promise<Void>) {
        logger.fine("Starting MCP server")

        mcpHandler = McpHandler(vertx, retainedStore, archiveHandler, dataCatalogStore) // McpHandler is initialized

        val router = Router.router(vertx)
        router.route().handler(BodyHandler.create())

        // Authentication handler for all MCP routes
        router.route(MCP_PATH).handler { ctx: RoutingContext ->
            if (!validateAuthentication(ctx)) {
                return@handler
            }
            ctx.next()
        }

        // Post handler for MCP requests
        router.post(MCP_PATH).handler { ctx: RoutingContext ->
            logger.fine("Post request received for MCP at path $MCP_PATH")
            val body = ctx.body().asJsonObject()

            mcpHandler!!.handleRequest(body, localAgent = ctx.get<String>(LOCAL_AGENT) != null)
                .onComplete { ar ->
                    if (ar.succeeded()) {
                        val result: JsonObject? = ar.result()
                        if (result != null) {
                            // Regular request with response - return JSON
                            ctx.response()
                                .putHeader("Content-Type", "application/json")
                                .end(result.encode())
                        } else {
                            // For notifications (no id) - send 202 Accepted with empty body
                            // Per MCP spec: 202 acknowledges receipt without requiring a response
                            ctx.response()
                                .setStatusCode(202)
                                .end()
                        }
                    } else {
                        ctx.response()
                            .setStatusCode(500)
                            .putHeader("Content-Type", "application/json")
                            .end(
                                JsonObject()
                                    .put("jsonrpc", "2.0")
                                    .put("error", JsonObject()
                                        .put("code", -32603)
                                        .put("message", ar.cause()?.message ?: "Unknown error"))
                                    .encode()
                            )
                    }
                }
        }

        // Get handler for MCP
        /*
        router.get(MCP_PATH).handler { ctx: RoutingContext ->
            logger.warning("GET request received for $MCP_PATH. This endpoint does not support GET requests for SSE in this configuration.")
            ctx.response()
                .setStatusCode(405) // 405 Method Not Allowed
                .putHeader("Content-Type", "application/json")
                .end(
                    JsonObject()
                        .put("error", "GET method on $MCP_PATH is not acceptable. Server-Sent Events (SSE) are not supported or enabled for this path.")
                        .encode()
                )
        }
        */
        // Get handler for MCP
        router.get(MCP_PATH).handler { ctx: RoutingContext ->
            logger.fine("Get request received for MCP")
            val response = ctx.response()
            response.putHeader("Content-Type", "text/event-stream")
                .putHeader("Cache-Control", "no-cache")
                .putHeader("Connection", "keep-alive")
                .putHeader("Access-Control-Allow-Origin", "*")
                .setChunked(true)

            val connectionId = UUID.randomUUID().toString()
            val connection = Connection(connectionId, response)
            connections[connectionId] = connection

            // Register session in SessionHandler
            val clientId = "mcp-$connectionId"
            val information = JsonObject()
            information.put("RemoteAddress", ctx.request().remoteAddress()?.toString() ?: "")
            information.put("LocalAddress", ctx.request().localAddress()?.toString() ?: "")
            information.put("ProtocolVersion", "MCP")
            information.put("SSL", ctx.request().isSSL)

            // Extract authenticated username from token context if validated earlier
            val authHeader = ctx.request().getHeader("Authorization")
            val token = JwtService.extractTokenFromHeader(authHeader)
            val username = token?.let { JwtService.extractUsername(it) } ?: if (userManager.isUserManagementEnabled() && userManager.isAnonymousEnabled()) "Anonymous" else null
            username?.let { information.put("User", it) }

            sessionHandler.setClient(clientId, true, information).onComplete { ar ->
                if (ar.succeeded()) {
                    sessionHandler.onlineClient(clientId)
                }
            }

            // Register EventBus consumer for command execution (e.g. disconnect from dashboard)
            val commandConsumer = vertx.eventBus().consumer<JsonObject>(at.rocworks.bus.EventBusAddresses.Client.commands(clientId)) { msg ->
                val command = msg.body()
                if (command.getString(Const.COMMAND_KEY) == Const.COMMAND_DISCONNECT) {
                    logger.info("MCP client [$clientId] disconnect command received via EventBus")
                    response.end()
                    msg.reply(JsonObject().put("Connected", false))
                }
            }

            // Send initial endpoint event as required by MCP SSE transport spec
            response.write("event: endpoint\ndata: /mcp?sessionId=$connectionId\n\n")

            // Send heartbeat every 30 seconds (using SSE comment syntax to keep-alive without JSON-RPC decoding errors)
            val timerId = vertx.setPeriodic(30000, Handler { id: Long? ->
                if (connections.containsKey(connectionId)) {
                    response.write(": heartbeat\n\n")
                }
            })

            // Handle connection close
            response.closeHandler { _ ->
                vertx.cancelTimer(timerId)
                connections.remove(connectionId)
                commandConsumer.unregister()
                sessionHandler.delClient(clientId)
                logger.fine("Connection closed: $connectionId")
            }

            // Handle client disconnect
            response.exceptionHandler { throwable: Throwable? ->
                vertx.cancelTimer(timerId)
                connections.remove(connectionId)
                commandConsumer.unregister()
                sessionHandler.delClient(clientId)
                logger.severe("Connection error: " + connectionId + " - " + throwable!!.message)
            }
        }


        // HTTP server setup
        val options = HttpServerOptions()
            .setPort(port)
            .setHost(host)

        vertx.createHttpServer(options)
            .requestHandler(router)
            .listen()
            .onSuccess { server ->
                logger.info("MCP Server started on port ${server.actualPort()} with path $MCP_PATH")
                startPromise.complete()
            }
            .onFailure { error ->
                logger.severe("MCP Server failed to start $error")
                startPromise.fail(error)
            }
    }

    private fun sendJsonRpcMessage(
        connection: Connection,
        jsonRpcObj: JsonObject
    ) {
        if (!jsonRpcObj.containsKey("jsonrpc")) {
            jsonRpcObj.put("jsonrpc", "2.0")
        }
        connection.response.write("event: message\ndata: ${jsonRpcObj.encode()}\n\n")
        logger.finer("Sent JSON-RPC message to connection ${connection.connectionId}: $jsonRpcObj")
    }

    /**
     * Validate authentication for MCP requests.
     * If user management is disabled, authentication is skipped.
     * Otherwise, a valid JWT Bearer token is required.
     */
    private fun validateAuthentication(ctx: RoutingContext): Boolean {
        val token = JwtService.extractTokenFromHeader(ctx.request().getHeader("Authorization"))
        if (token != null && McpAgentCredentials.isAgentToken(token)) {
            // Look at the actual TCP peer, not request headers or forwarded addresses.
            val peer = ctx.request().connection().remoteAddress().hostAddress()
            val agent = if (peer == "127.0.0.1" && ctx.request().method() == HttpMethod.POST) {
                agentCredentials.validate(token)
            } else null
            return if (agent != null) {
                ctx.put(LOCAL_AGENT, agent)
                true
            } else {
                ctx.response().setStatusCode(401).putHeader("WWW-Authenticate", "Bearer error=\"invalid_token\"").end()
                false
            }
        }

        if (!userManager.isUserManagementEnabled()) {
            logger.fine("User management disabled, allowing MCP request")
            return true
        }

        if (token == null) {
            if (userManager.isAnonymousEnabled()) {
                logger.fine("MCP request allowed for Anonymous user")
                return true
            }
            logger.warning("MCP request rejected: No Authorization header")
            ctx.response()
                .setStatusCode(401)
                .putHeader("Content-Type", "application/json")
                .putHeader("WWW-Authenticate", "Bearer")
                .end(JsonObject()
                    .put("jsonrpc", "2.0")
                    .put("error", JsonObject()
                        .put("code", -32600)
                        .put("message", "Authentication required. Provide a valid Bearer token."))
                    .encode())
            return false
        }

        // Validate the token
        val username = JwtService.extractUsername(token)
        if (username == null || JwtService.isTokenExpired(token)) {
            logger.warning("MCP request rejected: Invalid or expired token")
            ctx.response()
                .setStatusCode(401)
                .putHeader("Content-Type", "application/json")
                .putHeader("WWW-Authenticate", "Bearer error=\"invalid_token\"")
                .end(JsonObject()
                    .put("jsonrpc", "2.0")
                    .put("error", JsonObject()
                        .put("code", -32600)
                        .put("message", "Invalid or expired token"))
                    .encode())
            return false
        }

        if (userManager.isUserManagementEnabled()) {
            val user = userManager.getUser(username)
            if (user == null || !user.enabled) {
                logger.warning("MCP request rejected: User account disabled or not found")
                ctx.response()
                    .setStatusCode(401)
                    .putHeader("Content-Type", "application/json")
                    .putHeader("WWW-Authenticate", "Bearer error=\"invalid_token\"")
                    .end(JsonObject()
                        .put("jsonrpc", "2.0")
                        .put("error", JsonObject()
                            .put("code", -32600)
                            .put("message", "User account disabled or not found"))
                        .encode())
                return false
            }
        }

        logger.fine("MCP request authenticated for user: $username")
        return true
    }
}
