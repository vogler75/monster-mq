package at.rocworks.agents

import at.rocworks.stores.DeviceConfig
import at.rocworks.stores.IDeviceConfigStore
import io.vertx.core.AbstractVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import org.junit.Assert.*
import org.junit.Test
import org.mockito.Mockito.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit.SECONDS

class AgentExtensionTest {
    @Test
    fun broadcastsWildcardUpdatesAndRemovesOldNodeAssignment() {
        val vertx = Vertx.vertx()
        val events = LinkedBlockingQueue<String>()
        try {
            for (node in listOf("node-1", "node-2")) {
                vertx.deployVerticle(AgentExtension(node, emptyStore(), { _, _, _, _ -> Future.succeededFuture() }) { device -> testAgent(events, node, device) }).awaitTest()
            }
            val initial = agent("demo", "*")
            AgentExtension.publishConfigChange(vertx, "add", initial.name, initial)
            assertEquals(setOf("start:node-1:demo", "start:node-2:demo"), setOf(events.next(), events.next()))
            AgentExtension.publishConfigChange(vertx, "update", initial.name, initial.copy(nodeId = "node-2"))
            assertEquals(setOf("stop:node-1:demo", "stop:node-2:demo", "start:node-2:demo"),
                setOf(events.next(), events.next(), events.next()))
            AgentExtension.publishConfigChange(vertx, "delete", initial.name)
            assertEquals("stop:node-2:demo", events.next())
            vertx.awaitDeploymentCount(2)
        } finally {
            vertx.close().awaitTest()
        }
    }

    @Test
    fun updateAndDisableWaitForSlowDeploymentWithoutBlockingOtherAgents() {
        val vertx = Vertx.vertx()
        val events = LinkedBlockingQueue<String>()
        val started = Promise.promise<Void>()
        try {
            val extension = AgentExtension("local", emptyStore()) { device ->
                testAgent(events, "local", device, started.future().takeIf { device.config.getBoolean("slow", false) })
            }
            vertx.deployVerticle(extension).awaitTest()
            val slow = agent("demo", "local").copy(config = JsonObject().put("slow", true))
            AgentExtension.publishConfigChange(vertx, "add", slow.name, slow)
            assertEquals("start:local:demo", events.next())
            AgentExtension.publishConfigChange(vertx, "update", slow.name, slow.copy(config = JsonObject()))
            AgentExtension.publishConfigChange(vertx, "toggle", slow.name, slow.copy(enabled = false))
            val other = agent("other", "local")
            AgentExtension.publishConfigChange(vertx, "add", other.name, other)
            assertEquals("start:local:other", events.next())
            started.complete()
            assertEquals(listOf("stop:local:demo", "start:local:demo", "stop:local:demo"), List(3) { events.next() })
            vertx.awaitDeploymentCount(2)
        } finally {
            started.tryComplete()
            vertx.close().awaitTest()
        }
    }

    @Test
    fun deletionPurgesAfterStopEvenForAnAlreadyDisabledAgent() {
        val vertx = Vertx.vertx()
        val events = LinkedBlockingQueue<String>()
        try {
            val extension = AgentExtension("local", emptyStore(), { name, _, _, _ ->
                events.add("purge:$name")
                Future.succeededFuture()
            }) { device -> testAgent(events, "local", device) }
            vertx.deployVerticle(extension).awaitTest()
            val demo = agent("demo", "local")
            AgentExtension.publishConfigChange(vertx, "add", demo.name, demo)
            assertEquals("start:local:demo", events.next())
            AgentExtension.publishConfigChange(vertx, "delete", demo.name)
            assertEquals("stop:local:demo", events.next())
            assertEquals("purge:demo", events.next())
            AgentExtension.publishConfigChange(vertx, "delete", "disabled")
            assertEquals("purge:disabled", events.next())
        } finally {
            vertx.close().awaitTest()
        }
    }

    private fun emptyStore(): IDeviceConfigStore = mock(IDeviceConfigStore::class.java).also {
        `when`(it.initialize()).thenReturn(Future.succeededFuture())
        `when`(it.getAllDevices()).thenReturn(Future.succeededFuture(emptyList()))
        `when`(it.getDevice(anyString())).thenReturn(Future.succeededFuture<DeviceConfig?>(null))
        `when`(it.close()).thenReturn(Future.succeededFuture())
    }

    private fun agent(name: String, node: String) = DeviceConfig(name, name, node, JsonObject(), type = DeviceConfig.DEVICE_TYPE_AGENT)

    private fun testAgent(events: LinkedBlockingQueue<String>, node: String, device: DeviceConfig, startGate: Future<Void>? = null) =
        object : AbstractVerticle() {
            override fun start(startPromise: Promise<Void>) {
                events.add("start:$node:${device.name}")
                if (startGate == null) startPromise.complete() else startGate.onComplete(startPromise)
            }

            override fun stop() { events.add("stop:$node:${device.name}") }
        }

    private fun Vertx.awaitDeploymentCount(expected: Int) {
        // stop() records the event before Vert.x removes the completed deployment.
        val deadline = System.nanoTime() + SECONDS.toNanos(5)
        while (deploymentIDs().size != expected && System.nanoTime() < deadline) Thread.sleep(5)
        assertEquals(expected, deploymentIDs().size)
    }

    private fun LinkedBlockingQueue<String>.next(): String = checkNotNull(poll(5, SECONDS)) { "Missing lifecycle event" }
    private fun <T> Future<T>.awaitTest(): T = toCompletionStage().toCompletableFuture().get(5, SECONDS)
}
