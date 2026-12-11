package at.rocworks.agents

import at.rocworks.stores.DeviceConfig
import at.rocworks.stores.IDeviceConfigStore
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertEquals
import org.junit.Test
import org.mockito.Mockito.*
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger

class AgentMcpClientsTest {
    @Test(timeout = 15_000)
    fun awaitsAsyncConfigAndCompletesHandshakeWithOnlyOneEventLoop() {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1))
        try {
            val initializes = AtomicInteger()
            val server = vertx.createHttpServer().requestHandler { request ->
                if (request.method() != HttpMethod.POST) {
                    request.response().setStatusCode(405).end()
                } else {
                    request.body().onSuccess { body ->
                        val rpc = body.toJsonObject()
                        if (rpc.getString("method") == "initialize") {
                            initializes.incrementAndGet()
                            val result = JsonObject().put("protocolVersion", rpc.getJsonObject("params").getString("protocolVersion"))
                                .put("capabilities", JsonObject()).put("serverInfo", JsonObject().put("name", "test").put("version", "1"))
                            vertx.setTimer(30) {
                                request.response().putHeader("Content-Type", "application/json")
                                    .end(JsonObject().put("jsonrpc", "2.0").put("id", rpc.getValue("id")).put("result", result).encode())
                            }
                        } else {
                            request.response().setStatusCode(202).end()
                        }
                    }
                }
            }.listen(0, "127.0.0.1").awaitTest()
            val store = mock(IDeviceConfigStore::class.java)
            val config = DeviceConfig("local-mcp", "test", "local",
                JsonObject().put("url", "http://127.0.0.1:${server.actualPort()}/mcp"), type = DeviceConfig.DEVICE_TYPE_MCP_SERVER)
            val eventLoop = vertx.orCreateContext
            `when`(store.getDevice("local-mcp")).thenAnswer {
                val lookup = Promise.promise<DeviceConfig?>()
                eventLoop.runOnContext { lookup.complete(config) }
                lookup.future()
            }
            val unsupported = config.copy(name = "unsupported", config = config.config.copy().put("transport", "stdio"))
            `when`(store.getDevice("unsupported")).thenReturn(Future.succeededFuture(unsupported))
            val result = Promise.promise<Int>()
            eventLoop.runOnContext {
                AgentMcpClients.start(vertx, store, listOf("local-mcp", "unsupported"), null, "agent")
                    .compose { clients -> AgentMcpClients.close(vertx, clients).map(clients.size) }
                    .onComplete(result)
            }
            assertEquals(1, result.future().awaitTest())
            assertEquals(1, initializes.get())
        } finally {
            vertx.close().awaitTest()
        }
    }

    private fun <T> Future<T>.awaitTest(): T = toCompletionStage().toCompletableFuture().get(6, SECONDS)
}
