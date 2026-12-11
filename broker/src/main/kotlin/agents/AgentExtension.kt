package at.rocworks.agents

import at.rocworks.Monster
import at.rocworks.Utils
import at.rocworks.stores.DeviceConfig
import at.rocworks.stores.DeviceConfigStoreFactory
import at.rocworks.stores.IDeviceConfigStore
import io.vertx.core.AbstractVerticle
import io.vertx.core.DeploymentOptions
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Verticle
import io.vertx.core.Vertx
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.json.JsonObject
import java.time.Instant
import java.util.concurrent.Callable

/** Cluster-aware coordinator for agent deployments. All lifecycle state belongs to this verticle's context. */
class AgentExtension internal constructor(
    private val nodeIdOverride: String?,
    private val storeOverride: IDeviceConfigStore?,
    private val purgeHistory: (String, Instant, JsonObject, Vertx) -> Future<Void> = MonsterChatMemoryStore::purgeAgent,
    private val executorFactory: (DeviceConfig) -> Verticle
) : AbstractVerticle() {
    constructor() : this(null, null, executorFactory = ::AgentExecutor)

    private val logger = Utils.getLogger(AgentExtension::class.java)
    private lateinit var deviceStore: IDeviceConfigStore
    private lateinit var currentNodeId: String
    private val agentVerticles = mutableMapOf<String, String>() // agent name -> deployment ID
    private val changes = mutableMapOf<String, Future<Void>>()
    private val initialDeployments = Promise.promise<Void>()
    private var configConsumer: MessageConsumer<JsonObject>? = null
    private var stopping = false

    companion object {
        const val ADDRESS_AGENT_CONFIG_CHANGED = "agent.config.changed"

        internal fun publishConfigChange(vertx: Vertx, operation: String, name: String, device: DeviceConfig? = null) {
            val change = JsonObject().put("operation", operation).put("deviceName", name)
                .put("deviceType", DeviceConfig.DEVICE_TYPE_AGENT)
            if (device != null) change.put("device", device.toJsonObject())
            vertx.eventBus().publish(ADDRESS_AGENT_CONFIG_CHANGED, change)
        }
    }

    override fun start(startPromise: Promise<Void>) {
        currentNodeId = nodeIdOverride ?: Monster.getClusterNodeId(vertx)
        initializeDeviceStore()
            .compose {
                // Subscribe first so changes received while deploying the initial snapshot aren't lost.
                vertx.eventBus().consumer<JsonObject>(ADDRESS_AGENT_CONFIG_CHANGED) { message ->
                    handleConfigChange(message.body())
                }.also { configConsumer = it }.completion()
            }
            .compose { loadAndDeployAgents() }
            .onComplete { result ->
                initialDeployments.handle(result)
                if (result.failed()) logger.severe("Failed to start AgentExtension: ${result.cause().message}")
                startPromise.handle(result)
            }
    }

    override fun stop(stopPromise: Promise<Void>) {
        stopping = true
        val unregistered = configConsumer?.unregister() ?: Future.succeededFuture()
        unregistered.transform { Future.join(changes.values.toList()).mapEmpty<Void>() }
            .transform {
                Future.join(agentVerticles.keys.toList().map(::undeployAgent)).mapEmpty<Void>()
            }
            .transform { result ->
                val closed = if (::deviceStore.isInitialized) deviceStore.close() else Future.succeededFuture()
                closed.compose { if (result.succeeded()) Future.succeededFuture<Void>() else Future.failedFuture(result.cause()) }
            }
            .onComplete(stopPromise)
    }

    private fun initializeDeviceStore(): Future<Void> {
        val config = context.config()
        val configStoreType = Monster.getConfigStoreType(config)
        val store = storeOverride ?: if (configStoreType != "NONE") {
            DeviceConfigStoreFactory.create(configStoreType, config, vertx)
        } else null
        if (store == null) {
            return Future.failedFuture("No DeviceConfigStore available (ConfigStoreType: $configStoreType), AgentExtension disabled")
        }
        deviceStore = store
        return store.initialize()
    }

    private fun shouldDeploy(device: DeviceConfig): Boolean =
        device.type == DeviceConfig.DEVICE_TYPE_AGENT && device.enabled &&
            (device.nodeId == "*" || device.nodeId == currentNodeId)

    private fun loadAndDeployAgents(): Future<Void> = deviceStore.getAllDevices().compose { devices ->
        val deployments = devices.filter(::shouldDeploy).map { agent ->
            deployAgent(agent).recover { error ->
                logger.warning("Failed to deploy agent ${agent.name}: ${error.message}")
                Future.succeededFuture()
            }
        }
        Future.all(deployments).mapEmpty()
    }

    private fun deployAgent(device: DeviceConfig): Future<Void> {
        return try {
            val options = DeploymentOptions().setConfig(context.config())
            vertx.deployVerticle(executorFactory(device), options).map { deploymentId ->
                agentVerticles[device.name] = deploymentId
                logger.info("Deployed agent ${device.name} (deploymentId: $deploymentId)")
                null
            }
        } catch (e: Exception) {
            Future.failedFuture(e)
        }
    }

    private fun undeployAgent(name: String): Future<Void> {
        val id = agentVerticles[name] ?: return Future.succeededFuture()
        return vertx.undeploy(id).recover { error ->
            // Do not launch a replacement while the old deployment is still alive.
            if (id in vertx.deploymentIDs()) Future.failedFuture(error) else Future.succeededFuture()
        }.onSuccess {
            agentVerticles.remove(name)
            logger.info("Undeployed agent $name")
        }
    }

    private fun handleConfigChange(change: JsonObject) {
        if (stopping) return
        val operation = change.getString("operation")
        val name = change.getString("deviceName") ?: return
        if (operation !in setOf("add", "update", "toggle", "delete")) {
            logger.warning("Unknown agent config change operation: $operation")
            return
        }
        val device = try {
            if (operation == "delete") null else DeviceConfig.fromJsonObject(change.getJsonObject("device"))
        } catch (e: Exception) {
            logger.warning("Invalid agent config change for $name: ${e.message}")
            return
        }
        if (device != null && (device.name != name || device.type != DeviceConfig.DEVICE_TYPE_AGENT)) {
            logger.warning("Ignoring agent config change with mismatched device data for $name")
            return
        }

        val previous = changes[name] ?: Future.succeededFuture()
        val completion = Promise.promise<Void>()
        val current = completion.future()
        changes[name] = current
        previous.transform { initialDeployments.future() }.compose {
            when {
                stopping -> Future.succeededFuture()
                operation == "delete" -> handleDeletion(name)
                else -> undeployAgent(name).compose {
                    if (!stopping && device != null && shouldDeploy(device)) deployAgent(device)
                    else Future.succeededFuture()
                }
            }
        }.onComplete { result ->
            if (changes[name] === current) changes.remove(name)
            if (result.failed()) logger.warning("Agent $operation failed for $name: ${result.cause().message}")
            completion.handle(result)
        }
    }

    private fun agentExists(name: String): Future<Boolean> =
        vertx.executeBlocking(Callable { deviceStore.getDevice(name) }, false).compose { it }
            .map { it?.type == DeviceConfig.DEVICE_TYPE_AGENT }

    private fun handleDeletion(name: String): Future<Void> = agentExists(name).compose { exists ->
        // A delayed notification must not tear down a newly created agent with the same name.
        if (exists) return@compose Future.succeededFuture()
        undeployAgent(name).compose {
            // Every node drains its local executor before deleting rows, and checks for recreation again.
            val cutoff = Instant.now()
            agentExists(name).compose { recreated ->
                if (recreated) Future.succeededFuture()
                else purgeHistory(name, cutoff, context.config(), vertx)
            }
        }
    }
}
