package at.rocworks

import at.rocworks.devices.opcua.OpcUaConnector
import at.rocworks.stores.DeviceConfig
import io.vertx.core.Context
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.IOException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

class OpcUaConnectorTest {
    @Test
    fun certificateLoadingRunsOnWorkerAndFailureStillAllowsStartup() {
        val vertx = Vertx.vertx()
        try {
            val loadedOnWorker = CompletableFuture<Boolean>()
            val connector = OpcUaConnector {
                loadedOnWorker.complete(Context.isOnWorkerThread())
                throw IOException("Keystore unavailable")
            }
            val config = JsonObject().put("endpointUrl", "invalid://test")
            val device = DeviceConfig("test", "opcua/test", "local", config)
            val options = DeploymentOptions().setConfig(JsonObject().put("device", device.toJsonObject()))

            vertx.deployVerticle(connector, options).toCompletionStage().toCompletableFuture()
                .get(10, TimeUnit.SECONDS)
            assertTrue(loadedOnWorker.getNow(false))
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)
        }
    }
}
