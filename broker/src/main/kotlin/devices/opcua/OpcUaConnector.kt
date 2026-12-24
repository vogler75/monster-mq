package at.rocworks.devices.opcua

import at.rocworks.Monster
import at.rocworks.Utils
import at.rocworks.data.BrokerMessage
import at.rocworks.bus.EventBusAddresses
import io.vertx.core.AbstractVerticle
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.json.JsonObject
import org.eclipse.milo.opcua.sdk.client.OpcUaClient
import org.eclipse.milo.opcua.sdk.client.OpcUaClientConfigBuilder
import org.eclipse.milo.opcua.sdk.client.identity.AnonymousProvider
import org.eclipse.milo.opcua.sdk.client.identity.IdentityProvider
import org.eclipse.milo.opcua.sdk.client.identity.UsernameProvider
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaMonitoredItem
import org.eclipse.milo.opcua.sdk.client.subscriptions.OpcUaSubscription
import org.eclipse.milo.opcua.stack.core.AttributeId
import org.eclipse.milo.opcua.stack.core.NodeIds
import org.eclipse.milo.opcua.stack.core.security.CertificateValidator
import org.eclipse.milo.opcua.stack.core.security.DefaultClientCertificateValidator
import org.eclipse.milo.opcua.stack.core.security.MemoryCertificateQuarantine
import org.eclipse.milo.opcua.stack.core.security.MemoryTrustListManager
import org.eclipse.milo.opcua.stack.core.security.SecurityPolicy
import org.eclipse.milo.opcua.stack.core.security.TrustListManager
import org.eclipse.milo.opcua.stack.core.types.builtin.*
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UByte
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UShort
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.UInteger
import org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.ULong
import org.eclipse.milo.opcua.stack.core.types.enumerated.*
import org.eclipse.milo.opcua.stack.core.types.structured.*
import org.eclipse.milo.opcua.stack.core.util.EndpointUtil
import java.nio.file.Files
import java.nio.file.Paths
import java.security.cert.X509Certificate
import java.util.concurrent.Callable
import at.rocworks.stores.DeviceConfig
import at.rocworks.stores.devices.OpcUaAddress
import at.rocworks.stores.devices.OpcUaConnectionConfig
import at.rocworks.stores.devices.OpcUaWriteConfig
import at.rocworks.data.BulkClientMessage
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.json.JsonArray
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.logging.Logger
import kotlin.concurrent.thread

/**
 * OPC UA Connector - Handles connection to a single OPC UA server
 *
 * Responsibilities:
 * - Maintains OPC UA client connection
 * - Handles MQTT subscription requests for OPC UA topics
 * - Browses OPC UA node trees for path-based subscriptions
 * - Publishes OPC UA value changes as MQTT messages
 * - Handles reconnection and error recovery
 */
class OpcUaConnector(
    private val loadKeyStore: (KeyStoreLoader) -> KeyStoreLoader = KeyStoreLoader::load
) : AbstractVerticle() {

    // Metrics counters (OPC UA -> MQTT is messagesIn; MQTT -> OPC UA future writes would be messagesOut)
    private val messagesInCounter = java.util.concurrent.atomic.AtomicLong(0)
    private val messagesOutCounter = java.util.concurrent.atomic.AtomicLong(0)
    private var lastMetricsReset = System.currentTimeMillis()

    private val logger: Logger = Utils.getLogger(this::class.java)

    // Device configuration
    private lateinit var deviceConfig: DeviceConfig
    private lateinit var opcUaConfig: OpcUaConnectionConfig

    // OPC UA client
    private var client: OpcUaClient? = null
    private var subscription: OpcUaSubscription? = null

    // Certificate management
    private var keyStoreLoader: KeyStoreLoader? = null
    private var trustListManager: TrustListManager? = null
    private var trustListPersister: TrustListPersister? = null

    // Connection state
    private var isConnected = false
    private var isReconnecting = false
    private var reconnectTimerId: Long? = null
    private var healthCheckTimerId: Long? = null
    private var isStopped = false

    // Static address subscriptions
    private val addressSubscriptions = ConcurrentHashMap<String, AddressSubscription>() // address -> subscription

    // Write support
    private var writeConsumer: MessageConsumer<Any>? = null
    private var actionConsumer: MessageConsumer<JsonObject>? = null
    private val opcUaMonitoredItems = ConcurrentHashMap<String, OpcUaMonitoredItem>() // address -> item
    private val nodeDataTypeCache = ConcurrentHashMap<NodeId, String>()
    private val topicToNodeIdMap = ConcurrentHashMap<String, NodeId>()

    data class AddressSubscription(
        val address: OpcUaAddress,
        val opcUaNodeId: NodeId
    )

    override fun start(startPromise: Promise<Void>) {
        try {
            // Load device configuration
            val deviceJson = config().getJsonObject("device")
            deviceConfig = DeviceConfig.fromJsonObject(deviceJson)
            opcUaConfig = OpcUaConnectionConfig.fromJsonObject(deviceConfig.config)

            logger.info("Starting OpcUaConnector for device: ${deviceConfig.name}")

            initializeCertificates()
                .map {
                    setupMetricsEndpoint()
                    setupActionEndpoint()
                }
                .onFailure { startPromise.fail(it) }
                .onSuccess {
                    logger.info("OpcUaConnector for device ${deviceConfig.name} started successfully")
                    startPromise.complete()
                    startInitialConnection()
                }
        } catch (e: Exception) {
            logger.severe("Exception during OpcUaConnector startup: ${e.message}")
            startPromise.fail(e)
        }
    }

    // Keystore and trust-list I/O, RSA generation and hostname lookup can block.
    private fun initializeCertificates(): Future<Unit> =
        vertx.executeBlocking(Callable {
            try {
                // Pass device name to create unique certificate files per device
                keyStoreLoader = loadKeyStore(KeyStoreLoader(opcUaConfig.certificateConfig, deviceConfig.name))
                logger.info("Certificate management initialized for device: ${deviceConfig.name}")

                // Only initialize trust manager if we need certificate validation
                if (opcUaConfig.certificateConfig.validateServerCertificate) {
                    val securityDir = Paths.get(opcUaConfig.certificateConfig.securityDir)
                    Files.createDirectories(securityDir)

                    val deviceTrustedDir = securityDir.resolve("trusted-${deviceConfig.name.replace(Regex("[^a-zA-Z0-9-]"), "_")}")

                    // Mirror the PKI directory layout used previously so existing on-disk certs are honored.
                    val trustedCertsDir = deviceTrustedDir.resolve("trusted/certs")
                    val issuersCertsDir = deviceTrustedDir.resolve("issuers/certs")
                    val rejectedCertsDir = deviceTrustedDir.resolve("rejected/certs")
                    Files.createDirectories(trustedCertsDir)
                    Files.createDirectories(issuersCertsDir)
                    Files.createDirectories(rejectedCertsDir)

                    val persister = TrustListPersister(trustedCertsDir, issuersCertsDir)
                    val memoryTrustList = MemoryTrustListManager()
                    persister.loadInto(memoryTrustList)
                    trustListPersister = persister
                    trustListManager = memoryTrustList
                    logger.info("Trust store initialized for device ${deviceConfig.name} at: $deviceTrustedDir")
                } else {
                    trustListManager = null
                    trustListPersister = null
                    logger.info("Certificate validation disabled for device ${deviceConfig.name} - no trust store created")
                }
            } catch (e: Exception) {
                logger.warning("Failed to initialize certificates for device ${deviceConfig.name}: ${e.message}")
                if (opcUaConfig.certificateConfig.createSelfSigned) {
                    logger.warning("Certificate auto-creation failed. OPC UA connections may be limited to unsecured endpoints.")
                }
            }

        })

    private fun startInitialConnection() {
        // Attempt initial connection in the background - if it fails, reconnection will be scheduled
        connectToOpcUaServer()
            .compose { setupStaticSubscriptions() }
            .onComplete { result ->
                if (result.succeeded()) {
                    logger.info("Initial OPC UA connection successful for device ${deviceConfig.name}")
                    setupWriteSubscriptions()
                } else {
                    logger.warning("Initial OPC UA connection failed for device ${deviceConfig.name}: ${result.cause()?.message}. Will retry automatically.")
                }
            }
    }

    override fun stop(stopPromise: Promise<Void>) {
        logger.info("Stopping OpcUaConnector for device: ${deviceConfig.name}")
        isStopped = true

        // Teardown write subscriptions
        teardownWriteSubscriptions()

        // Teardown action consumer
        actionConsumer?.unregister()
        actionConsumer = null

        // Cancel any pending reconnection timer
        reconnectTimerId?.let { timerId ->
            vertx.cancelTimer(timerId)
            reconnectTimerId = null
            logger.info("Cancelled pending reconnection timer for device ${deviceConfig.name}")
        }

        disconnectFromOpcUaServer()
            .onComplete { result ->
                if (result.succeeded()) {
                    logger.info("OpcUaConnector for device ${deviceConfig.name} stopped successfully")
                } else {
                    logger.warning("Error during OpcUaConnector shutdown: ${result.cause()?.message}")
                }
                stopPromise.complete()
            }
        }

    private fun setupMetricsEndpoint() {
        val addr = EventBusAddresses.OpcUaBridge.connectorMetrics(deviceConfig.name)
        // Use regular consumer (cluster-wide) so GraphQL on any node can query metrics
        vertx.eventBus().consumer<JsonObject>(addr) { msg ->
            try {
                val now = System.currentTimeMillis()
                val elapsedMs = now - lastMetricsReset
                val elapsedSec = if (elapsedMs > 0) elapsedMs / 1000.0 else 1.0
                val inCount = messagesInCounter.getAndSet(0)
                val outCount = messagesOutCounter.getAndSet(0)
                lastMetricsReset = now
                val json = JsonObject()
                    .put("device", deviceConfig.name)
                    .put("messagesInRate", inCount / elapsedSec)
                    .put("messagesOutRate", outCount / elapsedSec)
                    .put("elapsedMs", elapsedMs)
                msg.reply(json)
            } catch (e: Exception) {
                msg.fail(500, e.message)
            }
        }
        logger.info("Registered OPC UA metrics endpoint for device ${deviceConfig.name} at address $addr")
    }

    private fun setupActionEndpoint() {
        val addr = EventBusAddresses.OpcUaBridge.connectorAction(deviceConfig.name)
        actionConsumer = vertx.eventBus().consumer<JsonObject>(addr) { msg ->
            try {
                val body = msg.body()
                val action = body.getString("action")
                when (action) {
                    "browse" -> {
                        val nodeIdStr = body.getString("nodeId") ?: "ns=0;i=84"
                        handleLiveBrowse(nodeIdStr, msg)
                    }
                    "read" -> {
                        val nodeIdStr = body.getString("nodeId") ?: ""
                        handleLiveRead(nodeIdStr, msg)
                    }
                    "status" -> {
                        msg.reply(JsonObject().put("connected", isConnected))
                    }
                    else -> {
                        msg.fail(400, "Unknown action: $action")
                    }
                }
            } catch (e: Exception) {
                msg.fail(500, e.message)
            }
        }
        logger.info("Registered OPC UA action endpoint for device ${deviceConfig.name} at address $addr")
    }

    private fun handleLiveBrowse(nodeIdStr: String, msg: io.vertx.core.eventbus.Message<JsonObject>) {
        val c = client
        if (c == null || !isConnected) {
            msg.fail(503, "OPC UA client not connected")
            return
        }

        vertx.executeBlocking(Callable {
            val nodeId = NodeId.parseOrNull(nodeIdStr)
                ?: throw IllegalArgumentException("Invalid NodeId: $nodeIdStr")

            val browseResult = c.browseAsync(
                BrowseDescription(
                    nodeId,
                    BrowseDirection.Forward,
                    NodeId.NULL_VALUE,
                    true,
                    Unsigned.uint(0),
                    Unsigned.uint(BrowseResultMask.All.value)
                )
            ).get()

            val references = browseResult.references ?: emptyArray()
            val jsonArr = JsonArray()

            if (references.isNotEmpty()) {
                val readValueIds = mutableListOf<ReadValueId>()
                
                references.forEach { ref ->
                    val childNodeId = toLocalNodeId(ref.nodeId)
                    if (childNodeId != null) {
                        readValueIds.add(ReadValueId(childNodeId, AttributeId.Description.uid(), null, QualifiedName.NULL_VALUE))
                        if (ref.nodeClass == NodeClass.Variable) {
                            readValueIds.add(ReadValueId(childNodeId, AttributeId.DataType.uid(), null, QualifiedName.NULL_VALUE))
                            readValueIds.add(ReadValueId(childNodeId, AttributeId.Value.uid(), null, QualifiedName.NULL_VALUE))
                            readValueIds.add(ReadValueId(childNodeId, AttributeId.UserAccessLevel.uid(), null, QualifiedName.NULL_VALUE))
                        }
                    }
                }

                val dataValues = if (readValueIds.isNotEmpty()) {
                    c.readAsync(0.0, TimestampsToReturn.Both, readValueIds).get().results?.toList() ?: emptyList()
                } else {
                    emptyList()
                }

                var dvIdx = 0
                references.forEach { ref ->
                    val childNodeId = toLocalNodeId(ref.nodeId)
                    if (childNodeId != null) {
                        val nodeJson = JsonObject()
                            .put("nodeId", childNodeId.toParseableString())
                            .put("browseName", ref.browseName?.name ?: "")
                            .put("displayName", ref.displayName?.text ?: "")
                            .put("nodeClass", ref.nodeClass?.name ?: "")
                            .put("hasChildren", ref.nodeClass == NodeClass.Object || ref.nodeClass == NodeClass.ObjectType)
                        
                        val descValue = dataValues.getOrNull(dvIdx++)
                        val description = descValue?.value?.value as? LocalizedText
                        nodeJson.put("description", description?.text ?: "")
                        
                        if (ref.nodeClass == NodeClass.Variable) {
                            val dtValue = dataValues.getOrNull(dvIdx++)
                            val dataTypeNodeId = dtValue?.value?.value as? NodeId
                            val dataTypeStr = dataTypeNodeId?.let { resolveDataTypeName(it) } ?: "Unknown"
                            nodeJson.put("dataType", dataTypeStr)

                            val valValue = dataValues.getOrNull(dvIdx++)
                            if (valValue != null) {
                                nodeJson.put("value", valValue.value.value?.toString() ?: "")
                                val timestamp = valValue.sourceTime ?: valValue.serverTime ?: DateTime.now()
                                nodeJson.put("timestamp", timestamp.javaInstant.toString())
                            } else {
                                nodeJson.put("value", "")
                                nodeJson.put("timestamp", "")
                            }

                            val alValue = dataValues.getOrNull(dvIdx++)
                            val accessLevel = alValue?.value?.value as? UByte ?: UByte.valueOf(0)
                            val writable = (accessLevel.toInt() and 2) != 0
                            nodeJson.put("writable", writable)
                        } else {
                            nodeJson.put("dataType", "")
                            nodeJson.put("value", "")
                            nodeJson.put("writable", false)
                            nodeJson.put("timestamp", "")
                        }

                        jsonArr.add(nodeJson)
                    }
                }
            }
            jsonArr
        }).onComplete { res ->
            if (res.succeeded()) {
                msg.reply(JsonObject().put("nodes", res.result()))
            } else {
                msg.fail(500, res.cause()?.message ?: "Unknown error")
            }
        }
    }

    private fun handleLiveRead(nodeIdStr: String, msg: io.vertx.core.eventbus.Message<JsonObject>) {
        val c = client
        if (c == null || !isConnected) {
            msg.fail(503, "OPC UA client not connected")
            return
        }

        vertx.executeBlocking(Callable {
            val nodeId = NodeId.parseOrNull(nodeIdStr)
                ?: throw IllegalArgumentException("Invalid NodeId: $nodeIdStr")

            val readValueIds = listOf(
                ReadValueId(nodeId, AttributeId.DisplayName.uid(), null, QualifiedName.NULL_VALUE),
                ReadValueId(nodeId, AttributeId.BrowseName.uid(), null, QualifiedName.NULL_VALUE),
                ReadValueId(nodeId, AttributeId.NodeClass.uid(), null, QualifiedName.NULL_VALUE),
                ReadValueId(nodeId, AttributeId.Description.uid(), null, QualifiedName.NULL_VALUE),
                ReadValueId(nodeId, AttributeId.DataType.uid(), null, QualifiedName.NULL_VALUE),
                ReadValueId(nodeId, AttributeId.Value.uid(), null, QualifiedName.NULL_VALUE),
                ReadValueId(nodeId, AttributeId.UserAccessLevel.uid(), null, QualifiedName.NULL_VALUE)
            )

            val dataValues: List<DataValue> = c.readAsync(0.0, TimestampsToReturn.Both, readValueIds).get().results?.toList() ?: emptyList()

            val displayName = (dataValues.getOrNull(0)?.value?.value as? LocalizedText)?.text ?: ""
            val browseName = (dataValues.getOrNull(1)?.value?.value as? QualifiedName)?.name ?: ""
            val nodeClassInt = dataValues.getOrNull(2)?.value?.value as? Int ?: 0
            val nodeClassName = NodeClass.from(nodeClassInt)?.name ?: "Unknown"
            val description = (dataValues.getOrNull(3)?.value?.value as? LocalizedText)?.text ?: ""
            val dataTypeNodeId = dataValues.getOrNull(4)?.value?.value as? NodeId
            val dataTypeStr = dataTypeNodeId?.let { resolveDataTypeName(it) } ?: "Unknown"
            
            val valValue = dataValues.getOrNull(5)
            val valueStr = valValue?.value?.value?.toString() ?: ""
            val timestamp = valValue?.sourceTime ?: valValue?.serverTime ?: DateTime.now()
            
            val accessLevel = dataValues.getOrNull(6)?.value?.value as? UByte ?: UByte.valueOf(0)
            val writable = (accessLevel.toInt() and 2) != 0

            JsonObject()
                .put("nodeId", nodeIdStr)
                .put("browseName", browseName)
                .put("displayName", displayName)
                .put("nodeClass", nodeClassName)
                .put("description", description)
                .put("dataType", dataTypeStr)
                .put("value", valueStr)
                .put("hasChildren", nodeClassName == "Object" || nodeClassName == "ObjectType")
                .put("writable", writable)
                .put("timestamp", timestamp.javaInstant.toString())
        }).onComplete { res ->
            if (res.succeeded()) {
                msg.reply(res.result())
            } else {
                msg.fail(500, res.cause()?.message ?: "Unknown error")
            }
        }
    }

    private fun resolveDataTypeName(nodeId: NodeId): String {
        if (nodeId.namespaceIndex.toInt() == 0) {
            val id = nodeId.identifier
            if (id is UInteger) {
                return when (id.toLong()) {
                    1L -> "Boolean"
                    2L -> "SByte"
                    3L -> "Byte"
                    4L -> "Int16"
                    5L -> "UInt16"
                    6L -> "Int32"
                    7L -> "UInt32"
                    8L -> "Int64"
                    9L -> "UInt64"
                    10L -> "Float"
                    11L -> "Double"
                    12L -> "String"
                    13L -> "DateTime"
                    14L -> "Guid"
                    15L -> "ByteString"
                    16L -> "XmlElement"
                    17L -> "NodeId"
                    18L -> "ExpandedNodeId"
                    19L -> "StatusCode"
                    20L -> "QualifiedName"
                    21L -> "LocalizedText"
                    22L -> "Structure"
                    23L -> "DataValue"
                    24L -> "BaseDataType"
                    25L -> "DiagnosticInfo"
                    else -> "ns=0;i=$id"
                }
            }
        }
        return nodeId.toParseableString()
    }

    private fun toLocalNodeId(expandedNodeId: ExpandedNodeId?): NodeId? {
        if (expandedNodeId == null) return null
        val ns = expandedNodeId.namespaceIndex
        val id = expandedNodeId.identifier
        return when (id) {
            is UInteger -> NodeId(ns, id)
            is String -> NodeId(ns, id)
            is java.util.UUID -> NodeId(ns, id)
            is ByteString -> NodeId(ns, id)
            is Number -> NodeId(ns, Unsigned.uint(id.toLong()))
            else -> null
        }
    }

    private fun setupStaticSubscriptions(): Future<Void> {
        val promise = Promise.promise<Void>()

        if (subscription == null) {
            promise.fail(Exception("OPC UA subscription not available"))
            return promise.future()
        }

        val addresses = opcUaConfig.addresses
        if (addresses.isEmpty()) {
            logger.info("No addresses configured for device ${deviceConfig.name}")
            promise.complete()
            return promise.future()
        }

        logger.info("Setting up ${addresses.size} static address subscriptions for device ${deviceConfig.name}")

        // Phase 1: Resolve all addresses to (address, nodeId, browsePath) tuples
        val resolveFutures = addresses.map { address ->
            parseAddressToNodeIds(address).map { nodeIdPairs ->
                nodeIdPairs.map { (nodeId, browsePath) -> Triple(address, nodeId, browsePath) }
            }
        }

        Future.all(resolveFutures.map { it.map { r -> r as Any } })
            .compose { compositeResult ->
                val allItems = mutableListOf<Triple<OpcUaAddress, NodeId, String>>()
                for (i in 0 until compositeResult.size()) {
                    @Suppress("UNCHECKED_CAST")
                    val items = compositeResult.resultAt<Any>(i) as? List<Triple<OpcUaAddress, NodeId, String>>
                    if (items != null) allItems.addAll(items)
                }

                if (allItems.isEmpty()) {
                    logger.warning("No nodes resolved for any configured address on device ${deviceConfig.name}")
                    return@compose Future.succeededFuture<Void>()
                }

                // Phase 2: Batch create monitored items
                val batchSize = opcUaConfig.monitoringParameters.monitoredItemsBatchSize
                val batches = allItems.chunked(batchSize)
                logger.info("Creating ${allItems.size} monitored items in ${batches.size} batch(es) for device ${deviceConfig.name}")

                val batchFutures = batches.map { batch -> createMonitoredItemsBatch(batch) }
                Future.all(batchFutures).map { null as Void? }
            }
            .onComplete { result ->
                if (result.succeeded()) {
                    logger.info("Successfully set up address subscriptions for device ${deviceConfig.name}")
                    promise.complete()
                } else {
                    logger.severe("Failed to set up address subscriptions: ${result.cause()?.message}")
                    promise.fail(result.cause())
                }
            }

        return promise.future()
    }

    /**
     * Create monitored items in a single batch request to reduce round-trips to the OPC UA server.
     */
    private fun createMonitoredItemsBatch(items: List<Triple<OpcUaAddress, NodeId, String>>): Future<Void> {
        val promise = Promise.promise<Void>()

        val sub = subscription
        if (sub == null) {
            promise.fail(Exception("OPC UA subscription not available"))
            return promise.future()
        }

        thread {
            try {
                val createdItems = items.map { (address, nodeId, browsePath) ->
                    val item = OpcUaMonitoredItem.newDataItem(nodeId)
                    item.setSamplingInterval(opcUaConfig.monitoringParameters.samplingInterval)
                    item.setQueueSize(Unsigned.uint(opcUaConfig.monitoringParameters.bufferSize))
                    item.setDiscardOldest(opcUaConfig.monitoringParameters.discardOldest)
                    item.setDataValueListener { _, dataValue ->
                        handleOpcUaValueChangeForAddress(address, nodeId, browsePath, dataValue)
                    }
                    item
                }
                sub.addMonitoredItems(createdItems)
                sub.createMonitoredItems()

                var successCount = 0
                createdItems.forEachIndexed { idx, item ->
                    val (address, nodeId, browsePath) = items[idx]
                    val createStatus = item.createResult.orElse(null)
                    if (createStatus != null && createStatus.isGood) {
                        addressSubscriptions[address.address] = AddressSubscription(address, nodeId)
                        opcUaMonitoredItems[address.address] = item

                        val mqttTopic = address.generateMqttTopic(
                            namespace = deviceConfig.namespace,
                            nodeId = nodeId.toParseableString(),
                            browsePath = browsePath
                        )
                        topicToNodeIdMap[mqttTopic] = nodeId

                        if (address.writable) {
                            val sessionHandler = Monster.getSessionHandler()
                            if (sessionHandler != null) {
                                val writeClientId = "opcua-write-${deviceConfig.name}"
                                sessionHandler.subscribeInternalClient(writeClientId, mqttTopic, opcUaConfig.writeConfig.qos)
                                logger.info("Subscribed to state topic for writing: $mqttTopic for device ${deviceConfig.name}")
                            }
                        }

                        successCount++
                        logger.fine { "Created monitored item for address ${address.address}, nodeId $nodeId" }
                    } else {
                        logger.warning("Failed to create monitored item for address ${address.address}: $createStatus")
                    }
                }

                if (successCount > 0) {
                    logger.info("Batch created $successCount/${items.size} monitored items successfully")
                    promise.complete()
                } else {
                    promise.fail(Exception("All ${items.size} monitored items in batch failed"))
                }
            } catch (e: Exception) {
                logger.severe("Failed to create monitored items batch: ${e.message}")
                promise.fail(e)
            }
        }

        return promise.future()
    }

    /**
     * Updates endpoint URL based on the updateEndpointUrl configuration flag
     * This is useful when connecting through load balancers or when the server advertises
     * internal addresses that are not reachable from the client.
     */
    private fun endpointUpdater(endpoint: EndpointDescription): EndpointDescription {
        return if (opcUaConfig.updateEndpointUrl) {
            val parts = opcUaConfig.endpointUrl.split("://", ":", "/")
            when {
                parts.size == 1 -> {
                    logger.fine { "Update endpoint to host [${parts[0]}]!" }
                    EndpointUtil.updateUrl(endpoint, parts[0])
                }
                parts.size > 1 -> {
                    val hostname = parts[1]
                    if (parts.size > 2) {
                        val port = parts[2].toIntOrNull()
                        if (port != null) {
                            logger.fine { "Update endpoint to host [$hostname] and port [$port]!" }
                            EndpointUtil.updateUrl(endpoint, hostname, port)
                        } else {
                            logger.fine { "Update endpoint to host [$hostname]!" }
                            EndpointUtil.updateUrl(endpoint, hostname)
                        }
                    } else {
                        logger.fine { "Update endpoint to host [$hostname]!" }
                        EndpointUtil.updateUrl(endpoint, hostname)
                    }
                }
                else -> {
                    logger.warning("Cannot split endpoint url [${opcUaConfig.endpointUrl}]")
                    endpoint
                }
            }
        } else {
            endpoint
        }
    }

    private fun createOpcUaClient(identityProvider: IdentityProvider): OpcUaClient {
        val securityPolicy = when (opcUaConfig.securityPolicy.uppercase()) {
            "NONE" -> SecurityPolicy.None
            "BASIC128RSA15" -> SecurityPolicy.Basic128Rsa15
            "BASIC256" -> SecurityPolicy.Basic256
            "BASIC256SHA256" -> SecurityPolicy.Basic256Sha256
            "AES128_SHA256_RSAOAEP" -> SecurityPolicy.Aes128_Sha256_RsaOaep
            "AES256_SHA256_RSAPSS" -> SecurityPolicy.Aes256_Sha256_RsaPss
            else -> SecurityPolicy.None
        }

        val certificateConfig = opcUaConfig.certificateConfig
        val updateEndpoint = opcUaConfig.updateEndpointUrl

        val endpointSelector: java.util.function.Function<List<EndpointDescription>, java.util.Optional<EndpointDescription>> =
            java.util.function.Function { endpoints ->
                endpoints.stream()
                    .filter { it.securityPolicyUri == securityPolicy.uri }
                    .map { if (updateEndpoint) endpointUpdater(it) else it }
                    .findFirst()
            }

        val transportConfigConsumer = java.util.function.Consumer<org.eclipse.milo.opcua.stack.transport.client.tcp.OpcTcpClientTransportConfigBuilder> { /* defaults */ }

        val configConsumer = java.util.function.Consumer<OpcUaClientConfigBuilder> { configBuilder ->
            configBuilder
                .setIdentityProvider(identityProvider)
                .setRequestTimeout(UInteger.valueOf(opcUaConfig.requestTimeout))
            if (securityPolicy != SecurityPolicy.None && keyStoreLoader?.clientCertificate != null) {
                logger.info("Creating OPC UA client with certificates (security policy: ${opcUaConfig.securityPolicy})")
                val cert = keyStoreLoader!!.clientCertificate!!
                val chain = keyStoreLoader!!.clientCertificateChain?.takeIf { it.isNotEmpty() } ?: arrayOf(cert)
                configBuilder
                    .setApplicationName(LocalizedText.english(certificateConfig.applicationName))
                    .setApplicationUri(certificateConfig.applicationUri)
                    .setCertificate(cert)
                    .setCertificateChain(chain)
                    .setKeyPair(keyStoreLoader!!.clientKeyPair)
                    .setCertificateValidator(createCertificateValidator())
            } else {
                logger.info("Creating OPC UA client without certificates (security policy: ${opcUaConfig.securityPolicy})")
            }
        }

        return OpcUaClient.create(opcUaConfig.endpointUrl, endpointSelector, transportConfigConsumer, configConsumer)
    }

    private fun connectToOpcUaServer(): Future<Void> {
        val promise = Promise.promise<Void>()

        if (isStopped) {
            promise.fail(Exception("Connector is stopped"))
            return promise.future()
        }

        if (isConnected || isReconnecting) {
            promise.complete()
            return promise.future()
        }

        isReconnecting = true

        thread {
            try {
                if (isStopped) {
                    isReconnecting = false
                    promise.fail(Exception("Connector stopped during connection attempt"))
                    return@thread
                }
                logger.info("Connecting to OPC UA server: ${opcUaConfig.endpointUrl}")

                // Set up identity provider
                val identityProvider: IdentityProvider = if (opcUaConfig.username != null) {
                    logger.info("Using username/password authentication for device ${deviceConfig.name} (user: ${opcUaConfig.username})")
                    UsernameProvider(opcUaConfig.username, opcUaConfig.password ?: "")
                } else {
                    logger.info("Using anonymous authentication for device ${deviceConfig.name}")
                    AnonymousProvider()
                }

                // Create client with certificate support
                client = createOpcUaClient(identityProvider)

                // Connect
                val connectFuture = client!!.connectAsync()
                connectFuture.whenComplete { _, throwable ->
                    if (isStopped) {
                        isReconnecting = false
                        disposeFailedClient()
                        promise.fail(Exception("Connector stopped during connection"))
                        return@whenComplete
                    }
                    if (throwable == null) {
                        isConnected = true
                        isReconnecting = false
                        logger.info("Connected to OPC UA server: ${opcUaConfig.endpointUrl}")

                        // Start periodic health check to detect disconnection
                        startHealthCheck()

                        // Create subscription
                        createOpcUaSubscription()
                            .onComplete { subResult ->
                                if (subResult.succeeded()) {
                                    promise.complete()
                                } else {
                                    logger.warning("Failed to create OPC UA subscription: ${subResult.cause()?.message}")
                                    isConnected = false
                                    scheduleReconnection()
                                    promise.fail(subResult.cause())
                                }
                            }
                    } else {
                        isReconnecting = false
                        logger.severe("Failed to connect to OPC UA server: ${throwable.message}")
                        disposeFailedClient()
                        scheduleReconnection()
                        promise.fail(throwable)
                    }
                }

            } catch (e: Exception) {
                isReconnecting = false
                logger.severe("Exception during OPC UA connection: ${e.message}")
                disposeFailedClient()
                scheduleReconnection()
                promise.fail(e)
            }
        }

        return promise.future()
    }

    private fun createOpcUaSubscription(): Future<Void> {
        val promise = Promise.promise<Void>()

        val c = client
        if (c == null || !isConnected) {
            promise.fail(Exception("OPC UA client not connected"))
            return promise.future()
        }

        thread {
            try {
                val sub = OpcUaSubscription(c, opcUaConfig.subscriptionSamplingInterval)
                sub.create()
                c.addSubscription(sub)
                subscription = sub
                logger.fine { "Created OPC UA subscription: ${sub.subscriptionId.orElse(null)}" }
                promise.complete()
            } catch (t: Throwable) {
                logger.severe("Failed to create OPC UA subscription: ${t.message}")
                promise.fail(t)
            }
        }

        return promise.future()
    }

    /**
     * Disconnect a client whose initial connection failed and detach it from
     * the connector. Milo's SessionFsm will keep retrying in the background
     * after a failed connect (e.g. Bad_SecurityChecksFailed) unless disconnect
     * is explicitly invoked, so we must shut the old client down before
     * creating a new one or leaving the connector idle.
     */
    private fun disposeFailedClient() {
        val failed = client ?: return
        client = null
        try {
            failed.disconnectAsync()
        } catch (e: Exception) {
            logger.fine { "Error disposing failed OPC UA client for device ${deviceConfig.name}: ${e.message}" }
        }
    }

    private fun disconnectFromOpcUaServer(): Future<Void> {
        val promise = Promise.promise<Void>()

        // Cancel any pending timers
        reconnectTimerId?.let { timerId ->
            vertx.cancelTimer(timerId)
            reconnectTimerId = null
        }
        stopHealthCheck()

        val currentClient = client
        client = null

        val finishCleanup = {
            isConnected = false
            isReconnecting = false
            subscription = null
            addressSubscriptions.clear()
            opcUaMonitoredItems.clear()
            promise.complete()
        }

        if (currentClient != null) {
            // Always call disconnect() on the Milo client, even if the initial
            // connection never succeeded. Milo's SessionFsm may be retrying in
            // the background (e.g. after Bad_SecurityChecksFailed); only an
            // explicit disconnect stops those internal reconnect attempts.
            try {
                currentClient.disconnectAsync().whenComplete { _, _ -> finishCleanup() }
            } catch (e: Exception) {
                logger.warning("Error invoking disconnect on OPC UA client for device ${deviceConfig.name}: ${e.message}")
                finishCleanup()
            }
        } else {
            finishCleanup()
        }

        return promise.future()
    }

    private fun startHealthCheck() {
        // Cancel any existing health check timer
        healthCheckTimerId?.let { timerId ->
            vertx.cancelTimer(timerId)
        }

        // Schedule periodic health checks to detect disconnection
        // Using reconnectDelay as the health check interval (typically 5 seconds)
        healthCheckTimerId = vertx.setPeriodic(opcUaConfig.reconnectDelay) {
            if (isConnected && !isReconnecting && client != null && subscription != null) {
                // Perform a simple read on the Servers node to verify connection is still alive
                try {
                    thread {
                        try {
                            val readFuture = client!!.readAsync(
                                0.0,
                                org.eclipse.milo.opcua.stack.core.types.enumerated.TimestampsToReturn.Neither,
                                listOf(
                                    org.eclipse.milo.opcua.stack.core.types.structured.ReadValueId(
                                        NodeIds.Server,
                                        org.eclipse.milo.opcua.stack.core.types.builtin.unsigned.Unsigned.uint(1),
                                        null,
                                        org.eclipse.milo.opcua.stack.core.types.builtin.QualifiedName.NULL_VALUE
                                    )
                                )
                            )

                            readFuture.get(opcUaConfig.requestTimeout, java.util.concurrent.TimeUnit.MILLISECONDS)
                            // If we get here, the read succeeded, connection is still alive
                            logger.fine { "OPC UA health check passed for device ${deviceConfig.name}" }

                        } catch (e: Exception) {
                            logger.warning("OPC UA health check failed for device ${deviceConfig.name}: ${e.message}")
                            if (isConnected) {
                                isConnected = false
                                scheduleReconnection()
                            }
                        }
                    }
                } catch (e: Exception) {
                    logger.warning("Error during OPC UA health check: ${e.message}")
                }
            }
        }
        logger.info("Started health check for device ${deviceConfig.name} with interval ${opcUaConfig.reconnectDelay}ms")
    }

    private fun stopHealthCheck() {
        healthCheckTimerId?.let { timerId ->
            vertx.cancelTimer(timerId)
            healthCheckTimerId = null
            logger.fine { "Cancelled health check for device ${deviceConfig.name}" }
        }
    }

    private fun scheduleReconnection() {
        if (isStopped) {
            logger.fine { "Skipping reconnection scheduling - connector is stopped for device ${deviceConfig.name}" }
            return
        }
        if (!isReconnecting) {
            // Cancel any existing reconnection timer
            reconnectTimerId?.let { timerId ->
                vertx.cancelTimer(timerId)
            }

            // Schedule new reconnection attempt
            reconnectTimerId = vertx.setTimer(opcUaConfig.reconnectDelay) {
                reconnectTimerId = null
                if (isStopped) {
                    logger.fine { "Skipping reconnection attempt - connector is stopped for device ${deviceConfig.name}" }
                    return@setTimer
                }
                if (!isConnected) {
                    logger.info("Attempting to reconnect to OPC UA server for device ${deviceConfig.name}...")
                    connectToOpcUaServer()
                        .compose { setupStaticSubscriptions() }
                        .onComplete { result ->
                            if (result.failed()) {
                                logger.warning("Reconnection failed for device ${deviceConfig.name}: ${result.cause()?.message}")
                                scheduleReconnection()
                            } else {
                                logger.info("Reconnection successful for device ${deviceConfig.name}")
                                setupWriteSubscriptions()
                            }
                        }
                }
            }
            logger.info("Scheduled reconnection for device ${deviceConfig.name} in ${opcUaConfig.reconnectDelay}ms")
        }
    }

    private fun parseAddressToNodeIds(address: OpcUaAddress): Future<List<Pair<NodeId, String>>> {
        val promise = Promise.promise<List<Pair<NodeId, String>>>()

        if (address.isNodeIdAddress()) {
            // Direct node ID address: node/<node-id>
            val nodeIdStr = address.getNodeId()
            if (nodeIdStr != null) {
                try {
                    val nodeId = NodeId.parseOrNull(nodeIdStr)
                    if (nodeId != null) {
                        promise.complete(listOf(Pair(nodeId, nodeIdStr)))
                    } else {
                        promise.fail(Exception("Invalid NodeId format: $nodeIdStr"))
                    }
                } catch (e: Exception) {
                    promise.fail(Exception("Failed to parse NodeId: $nodeIdStr", e))
                }
            } else {
                promise.fail(Exception("Invalid node address format: ${address.address}"))
            }
        } else if (address.isBrowsePathAddress()) {
            // Browse path address: path/<start-node-id>/level1/+/level3/#
            val browsePath = address.getBrowsePath()
            if (browsePath != null) {
                browsePathToNodeIds(browsePath)
                    .onComplete { result ->
                        if (result.succeeded()) {
                            promise.complete(result.result())
                        } else {
                            promise.fail(result.cause())
                        }
                    }
            } else {
                promise.fail(Exception("Invalid path address format: ${address.address}"))
            }
        } else {
            promise.fail(Exception("Unsupported address format: ${address.address}"))
        }

        return promise.future()
    }

    /**
     * Parse a browse path with support for escaped forward slashes
     * Example: "ns=2;s=85\/Mqtt\/home/Original/#" becomes ["ns=2;s=85/Mqtt/home", "Original", "#"]
     */
    private fun parsePathElements(browsePath: String): List<String> {
        val elements = mutableListOf<String>()
        val current = StringBuilder()
        var i = 0

        while (i < browsePath.length) {
            when {
                browsePath[i] == '\\' && i + 1 < browsePath.length && browsePath[i + 1] == '/' -> {
                    // Escaped forward slash - add literal '/' to current element
                    current.append('/')
                    i += 2
                }
                browsePath[i] == '/' -> {
                    // Path separator - finish current element and start new one
                    if (current.isNotEmpty()) {
                        elements.add(current.toString())
                        current.clear()
                    }
                    i++
                }
                else -> {
                    // Regular character
                    current.append(browsePath[i])
                    i++
                }
            }
        }

        // Add final element if any
        if (current.isNotEmpty()) {
            elements.add(current.toString())
        }

        return elements.filter { it.isNotEmpty() }
    }

    private fun browsePathToNodeIds(browsePath: String): Future<List<Pair<NodeId, String>>> {
        val promise = Promise.promise<List<Pair<NodeId, String>>>()

        if (client == null || !isConnected) {
            promise.fail(Exception("OPC UA client not connected"))
            return promise.future()
        }

        thread {
            var promiseCompleted = false
            try {
                val resolvedNodeIds = mutableListOf<Pair<NodeId, String>>()
                val pathElements = parsePathElements(browsePath)

                logger.fine { "Browse address [$browsePath] [${pathElements.joinToString("|")}]" }

                fun find(nodeStr: String, itemIdx: Int, path: String): Int {
                    val item = pathElements[itemIdx]
                    logger.finest("Find $nodeStr | $item ($itemIdx) | $path")

                    val nodeId = when (nodeStr) {
                        "Root" -> NodeIds.RootFolder
                        "Objects" -> NodeIds.ObjectsFolder
                        "Types" -> NodeIds.TypesFolder
                        "Views" -> NodeIds.ViewsFolder
                        else -> NodeId.parseOrNull(nodeStr)
                    }

                    if (nodeId != null) {
                        val browseResult = client!!.browseAsync(
                            BrowseDescription(
                                nodeId,
                                BrowseDirection.Forward,
                                NodeIds.References,
                                true,
                                Unsigned.uint(NodeClass.Variable.value or NodeClass.Object.value),
                                Unsigned.uint(BrowseResultMask.All.value)
                            )
                        ).get()

                        val refs = browseResult.references
                        if (refs != null) {
                            val filteredRefs = refs.filter {
                                it.referenceTypeId == NodeIds.Organizes ||
                                it.referenceTypeId == NodeIds.HasComponent ||
                                it.referenceTypeId == NodeIds.HasProperty
                            }

                            logger.finest("Find $nodeStr | $item ($itemIdx) | $path >>> Nodes: ${filteredRefs.joinToString { it.browseName.name ?: "unknown" }}")

                            val matchingRefs = filteredRefs.filter {
                                item == "#" || item == "+" || item == it.browseName.name
                            }

                            logger.finest("Find $nodeStr | $item ($itemIdx) | $path >>> Found: ${matchingRefs.joinToString { it.browseName.name ?: "unknown" }}")

                            val nextIdx = if (item != "#" && itemIdx + 1 < pathElements.size) itemIdx + 1 else itemIdx

                            return matchingRefs.sumOf { ref ->
                                val childNodeId = ref.nodeId.toNodeId(client!!.namespaceTable).orElse(null)
                                val browsePath = path + "/" + (ref.browseName.name ?: "unknown")

                                if (childNodeId != null) {
                                    when (ref.nodeClass) {
                                        NodeClass.Variable -> {
                                            val count = find(childNodeId.toParseableString(), nextIdx, browsePath)
                                            if (count > 0) {
                                                count
                                            } else {
                                                resolvedNodeIds.add(Pair(childNodeId, browsePath))
                                                1
                                            }
                                        }
                                        NodeClass.Object -> {
                                            find(childNodeId.toParseableString(), nextIdx, browsePath)
                                        }
                                        else -> 0
                                    }
                                } else 0
                            }
                        }
                    }
                    return 0
                }

                val start = pathElements.first()
                find(start, 1, start)

                logger.info("Browse path [$browsePath] resolved to ${resolvedNodeIds.size} nodes")
                if (!promiseCompleted) {
                    promiseCompleted = true
                    promise.complete(resolvedNodeIds)
                }

            } catch (e: Exception) {
                logger.severe("Error browsing path $browsePath: ${e.message}")
                if (!promiseCompleted) {
                    promiseCompleted = true
                    promise.fail(e)
                }
            }
        }

        return promise.future()
    }


    private fun createCertificateValidator(): CertificateValidator {
        val certificateConfig = opcUaConfig.certificateConfig

        // Stub validator that accepts everything; used when validation is disabled or no trust manager is set up.
        val acceptAllValidator = object : CertificateValidator {
            override fun validateCertificateChain(
                certificateChain: MutableList<X509Certificate>,
                applicationUri: String?,
                validHostNames: Array<out String?>?
            ) {
                // accept all
            }
        }

        if (!certificateConfig.validateServerCertificate) {
            logger.warning("Server certificate validation is disabled for device ${deviceConfig.name}")
            return acceptAllValidator
        }

        val tlm = trustListManager ?: run {
            logger.warning("Trust list manager not available - using insecure certificate validation for device ${deviceConfig.name}")
            return acceptAllValidator
        }

        if (certificateConfig.autoAcceptServerCertificates) {
            logger.info("Auto-accepting server certificates and adding to trust list for device ${deviceConfig.name}")
            return object : CertificateValidator {
                override fun validateCertificateChain(
                    certificateChain: List<X509Certificate>,
                    applicationUri: String?,
                    vararg validHostNames: String?
                ) {
                    if (certificateChain.isNotEmpty()) {
                        val certificate = certificateChain[0]
                        tlm.addTrustedCertificate(certificate)
                        trustListPersister?.persistTrusted(certificate)
                        logger.info("Auto-accepted server certificate: ${certificate.subjectX500Principal}")
                    }
                }
            }
        }

        // Standard validation, with empty-trust-store leniency mirroring the prior behavior.
        logger.info("Using trust list validation for device ${deviceConfig.name}")
        val quarantine = MemoryCertificateQuarantine()
        val defaultValidator = DefaultClientCertificateValidator(tlm, quarantine)
        return object : CertificateValidator {
            override fun validateCertificateChain(
                certificateChain: MutableList<X509Certificate>,
                applicationUri: String?,
                validHostNames: Array<out String?>?
            ) {
                if (tlm.trustedCertificates.isEmpty() && certificateChain.isNotEmpty()) {
                    val certificate = certificateChain[0]
                    logger.warning("Trust store is empty for device ${deviceConfig.name}; auto-accepting server certificate.")
                    tlm.addTrustedCertificate(certificate)
                    trustListPersister?.persistTrusted(certificate)
                    return
                }
                defaultValidator.validateCertificateChain(certificateChain, applicationUri, validHostNames)
            }
        }
    }

    private fun handleOpcUaValueChangeForAddress(address: OpcUaAddress, nodeId: NodeId, browsePath: String, dataValue: DataValue) {
        try {
            // Convert OPC UA value to MQTT message
            val value = dataValue.value.value
            val timestamp = dataValue.sourceTime?.javaInstant ?: Instant.now()
            val statusCode = dataValue.statusCode.value

            val payloadBytes = if (address.publishRaw) {
                (value?.toString() ?: "").toByteArray()
            } else {
                val payload = JsonObject()
                when (value) {
                    null -> payload.putNull("value")
                    is Boolean -> payload.put("value", value)
                    is Byte -> payload.put("value", value.toInt())
                    is Short -> payload.put("value", value.toInt())
                    is Int -> payload.put("value", value)
                    is Long -> payload.put("value", value)
                    is Float -> payload.put("value", value.toDouble())
                    is Double -> payload.put("value", value)
                    is String -> payload.put("value", value)
                    is UByte -> payload.put("value", value.toInt())
                    is UShort -> payload.put("value", value.toInt())
                    is UInteger -> payload.put("value", value.toLong())
                    is ULong -> payload.put("value", value.toLong())
                    else -> payload.put("value", value.toString())
                }
                payload.put("timestamp", timestamp.toString())
                    .put("status", statusCode)
                payload.encode().toByteArray()
            }

            // Generate MQTT topic based on publish mode
            val mqttTopic = address.generateMqttTopic(
                namespace = deviceConfig.namespace,
                nodeId = nodeId.toParseableString(),
                browsePath = browsePath
            )

            // Publish to the generated MQTT topic
            val mqttMessage = BrokerMessage(
                messageId = 0,
                topicName = mqttTopic,
                payload = payloadBytes,
                qosLevel = 0,
                isRetain = false,
                isDup = false,
                isQueued = false,
                clientId = "opcua-connector-${deviceConfig.name}",
                senderId = deviceConfig.name  // For loop prevention
            )

            // Publish directly to the MQTT message handler (like MQTT client does)
            try {
                val sessionHandler = Monster.getSessionHandler()
                if (sessionHandler != null) {
                    sessionHandler.publishMessage(mqttMessage)
                    messagesInCounter.incrementAndGet()
                    logger.fine { "Published OPC UA value change: $mqttTopic = $value (from ${address.address})" }
                } else {
                    logger.warning("SessionHandler not available for publishing OPC UA value to $mqttTopic")
                }
            } catch (e: Exception) {
                logger.severe("Error publishing OPC UA value to MQTT: ${e.message}")
            }

        } catch (e: Exception) {
            logger.severe("Error handling OPC UA value change for address ${address.address}: ${e.message}")
        }
    }

    // ======================== Write Support (MQTT -> OPC UA) ========================

    private fun setupWriteSubscriptions() {
        val writeConfig = opcUaConfig.writeConfig
        if (!writeConfig.enabled && !writeConfig.requestResponseEnabled) return

        val sessionHandler = Monster.getSessionHandler() ?: run {
            logger.warning("SessionHandler not available for write subscriptions on device ${deviceConfig.name}")
            return
        }

        val writeClientId = "opcua-write-${deviceConfig.name}"
        val namespace = deviceConfig.namespace

        // Register EventBus consumer for incoming MQTT messages
        if (writeConsumer == null) {
            writeConsumer = vertx.eventBus().consumer<Any>(EventBusAddresses.Client.messages(writeClientId)) { busMessage ->
                when (val body = busMessage.body()) {
                    is BrokerMessage -> handleWriteMessage(body)
                    is BulkClientMessage -> body.messages.forEach { handleWriteMessage(it) }
                    else -> logger.warning("Unknown message type in write handler: ${body::class.java}")
                }
            }
        }

        // Subscribe to fire&forget write topics
        if (writeConfig.enabled) {
            val fireForgetTopic = "$namespace/${writeConfig.topicPrefix}/#"
            sessionHandler.subscribeInternalClient(writeClientId, fireForgetTopic, writeConfig.qos)
            logger.info("Subscribed to fire&forget write topic: $fireForgetTopic for device ${deviceConfig.name}")
        }

        // Subscribe to request/response topics (read + write)
        if (writeConfig.requestResponseEnabled) {
            val requestTopic = "$namespace/${writeConfig.requestTopicPrefix}/#"
            sessionHandler.subscribeInternalClient(writeClientId, requestTopic, writeConfig.qos)
            logger.info("Subscribed to request/response topic: $requestTopic for device ${deviceConfig.name}")
        }
    }

    private fun teardownWriteSubscriptions() {
        writeConsumer?.unregister()
        writeConsumer = null
        topicToNodeIdMap.clear()
    }

    private fun handleWriteMessage(message: BrokerMessage) {
        // Loop prevention
        if (message.senderId == deviceConfig.name) return

        if (!isConnected || client == null) {
            logger.fine { "Not connected to OPC UA server, skipping request for ${message.topicName}" }
            return
        }

        val writeConfig = opcUaConfig.writeConfig
        val namespace = deviceConfig.namespace
        val topic = message.topicName

        val cachedNodeId = topicToNodeIdMap[topic]
        if (cachedNodeId != null) {
            try {
                val payloadStr = String(message.payload).trim()
                val payload = try {
                    JsonObject(payloadStr)
                } catch (e: Exception) {
                    if (payloadStr.isEmpty()) {
                        JsonObject()
                    } else {
                        JsonObject().put("value", payloadStr)
                    }
                }

                if (payload.containsKey("value")) {
                    val shouldRespond = payload.getBoolean("response", writeConfig.requestResponseEnabled)
                    executeSingleWrite(cachedNodeId.toParseableString(), payload, shouldRespond, topic)
                }
            } catch (e: Exception) {
                logger.severe("Direct state topic write failed for $topic: ${e.message}")
            }
            return
        }

        // Determine if this is fire&forget or request/response
        val fireForgetPrefix = "$namespace/${writeConfig.topicPrefix}"
        val requestPrefix = "$namespace/${writeConfig.requestTopicPrefix}"

        val isRequestResponse: Boolean
        val nodeIdPart: String

        when {
            topic.startsWith("$requestPrefix/") -> {
                isRequestResponse = true
                nodeIdPart = topic.removePrefix("$requestPrefix/")
            }
            topic == requestPrefix -> {
                // Batch on request/response base topic
                isRequestResponse = true
                nodeIdPart = ""
            }
            topic.startsWith("$fireForgetPrefix/") -> {
                isRequestResponse = false
                nodeIdPart = topic.removePrefix("$fireForgetPrefix/")
            }
            topic == fireForgetPrefix -> {
                // Batch write on fire&forget base topic
                isRequestResponse = false
                nodeIdPart = ""
            }
            else -> {
                logger.warning("Unexpected write/request topic: $topic")
                return
            }
        }

        try {
            val payloadStr = String(message.payload).trim()

            // Detect batch vs single: if payload starts with '[' it's a batch
            if (payloadStr.startsWith("[")) {
                val entries = JsonArray(payloadStr)
                executeBatch(entries, isRequestResponse, topic)
            } else if (nodeIdPart.isNotEmpty()) {
                val payload = try {
                    JsonObject(payloadStr)
                } catch (e: Exception) {
                    if (payloadStr.isEmpty()) {
                        JsonObject()
                    } else {
                        JsonObject().put("value", payloadStr)
                    }
                }

                // No "value" field → read, has "value" field → write
                if (payload.containsKey("value")) {
                    executeSingleWrite(nodeIdPart, payload, isRequestResponse, topic)
                } else if (isRequestResponse) {
                    executeSingleRead(nodeIdPart, topic)
                } else {
                    logger.warning("Read requires request/response topic, not fire&forget: $topic")
                }
            } else {
                logger.warning("Single read/write requires nodeId in topic path: $topic")
            }
        } catch (e: Exception) {
            logger.severe("Error parsing payload for topic $topic: ${e.message}")
            if (isRequestResponse) {
                publishErrorResponse(topic, null, e.message ?: "Unknown error")
            }
        }
    }

    private fun executeSingleRead(nodeIdStr: String, originalTopic: String) {
        thread {
            try {
                val nodeId = NodeId.parse(nodeIdStr)
                val readValueId = ReadValueId(
                    nodeId,
                    Unsigned.uint(13), // AttributeId.Value
                    null,
                    QualifiedName.NULL_VALUE
                )

                val readResponse = client!!.readAsync(
                    0.0,
                    TimestampsToReturn.Both,
                    listOf(readValueId)
                ).get(opcUaConfig.writeConfig.writeTimeout, TimeUnit.MILLISECONDS)

                val dataValue = readResponse.results!![0]
                val statusCode = dataValue.statusCode
                val value = dataValue.value.value
                val timestamp = dataValue.sourceTime?.javaInstant ?: Instant.now()

                val response = JsonObject()
                    .put("nodeId", nodeIdStr)
                    .put("status", statusCode.value)
                    .put("timestamp", timestamp.toString())

                // Convert OPC UA value to JSON (reuse read-path conversion logic)
                when (value) {
                    null -> response.putNull("value")
                    is Boolean -> response.put("value", value)
                    is Byte -> response.put("value", value.toInt())
                    is Short -> response.put("value", value.toInt())
                    is Int -> response.put("value", value)
                    is Long -> response.put("value", value)
                    is Float -> response.put("value", value.toDouble())
                    is Double -> response.put("value", value)
                    is String -> response.put("value", value)
                    is UByte -> response.put("value", value.toInt())
                    is UShort -> response.put("value", value.toInt())
                    is UInteger -> response.put("value", value.toLong())
                    is ULong -> response.put("value", value.toLong())
                    else -> response.put("value", value.toString())
                }

                logger.fine { "OPC UA read $nodeIdStr: value=$value status=$statusCode" }
                publishResponse(originalTopic, response.encode().toByteArray())
            } catch (e: Exception) {
                logger.severe("OPC UA read failed for $nodeIdStr: ${e.message}")
                publishErrorResponse(originalTopic, nodeIdStr, e.message ?: "Unknown error")
            }
        }
    }

    private fun executeSingleWrite(nodeIdStr: String, payload: JsonObject, isRequestResponse: Boolean, originalTopic: String) {
        thread {
            try {
                val nodeId = NodeId.parse(nodeIdStr)
                val value = payload.getValue("value")
                val dataTypeHint = payload.getString("dataType")
                val variant = convertJsonToVariant(value, dataTypeHint ?: try {
                    readNodeDataType(nodeId)
                } catch (e: Exception) {
                    logger.warning("Failed to automatically read DataType for node $nodeIdStr: ${e.message}")
                    null
                })
                val writeStatusCode = parseStatusCode(payload)
                val sourceTime = try {
                    payload.getString("timestamp")?.let { DateTime(Instant.parse(it)) }
                } catch (e: Exception) {
                    logger.warning("Failed to parse source timestamp: ${e.message}")
                    null
                }

                val writeValue = WriteValue(
                    nodeId,
                    Unsigned.uint(13), // AttributeId.Value
                    null,
                    DataValue(variant, writeStatusCode, sourceTime, null)
                )

                val writeResponse = client!!.writeAsync(listOf(writeValue))
                    .get(opcUaConfig.writeConfig.writeTimeout, TimeUnit.MILLISECONDS)

                val statusCode = writeResponse.results!![0]
                messagesOutCounter.incrementAndGet()
                logger.fine { "OPC UA write to $nodeIdStr: status=${statusCode}" }

                if (isRequestResponse) {
                    val response = JsonObject()
                        .put("nodeId", nodeIdStr)
                        .put("status", statusCode.value)
                        .put("timestamp", Instant.now().toString())
                    publishResponse(originalTopic, response.encode().toByteArray())
                }
            } catch (e: Exception) {
                logger.severe("OPC UA write failed for $nodeIdStr: ${e.message}")
                if (isRequestResponse) {
                    publishErrorResponse(originalTopic, nodeIdStr, e.message ?: "Unknown error")
                }
            }
        }
    }

    private fun executeBatch(entries: JsonArray, isRequestResponse: Boolean, originalTopic: String) {
        thread {
            try {
                // Separate reads and writes, preserving original indices
                data class ReadEntry(val index: Int, val nodeIdStr: String, val nodeId: NodeId)
                data class WriteEntry(val index: Int, val nodeIdStr: String, val writeValue: WriteValue)

                val reads = mutableListOf<ReadEntry>()
                val writes = mutableListOf<WriteEntry>()

                for (i in 0 until entries.size()) {
                    val entry = entries.getJsonObject(i)
                    val nodeIdStr = entry.getString("nodeId")
                    val nodeId = NodeId.parse(nodeIdStr)

                    if (entry.containsKey("value")) {
                        val dataTypeHint = entry.getString("dataType")
                        val variant = convertJsonToVariant(entry.getValue("value"), dataTypeHint ?: try {
                            readNodeDataType(nodeId)
                        } catch (e: Exception) {
                            logger.warning("Failed to automatically read DataType for node $nodeIdStr in batch: ${e.message}")
                            null
                        })
                        val statusCode = parseStatusCode(entry)
                        val sourceTime = try {
                            entry.getString("timestamp")?.let { DateTime(Instant.parse(it)) }
                        } catch (e: Exception) {
                            logger.warning("Failed to parse source timestamp in batch: ${e.message}")
                            null
                        }
                        writes.add(WriteEntry(i, nodeIdStr, WriteValue(
                            nodeId,
                            Unsigned.uint(13), // AttributeId.Value
                            null,
                            DataValue(variant, statusCode, sourceTime, null)
                        )))
                    } else {
                        reads.add(ReadEntry(i, nodeIdStr, nodeId))
                    }
                }

                // Results array matching input order
                val results = arrayOfNulls<JsonObject>(entries.size())
                val timeout = opcUaConfig.writeConfig.writeTimeout

                // Execute writes
                if (writes.isNotEmpty()) {
                    val writeResponse = client!!.writeAsync(writes.map { it.writeValue })
                        .get(timeout, TimeUnit.MILLISECONDS)
                    messagesOutCounter.addAndGet(writes.size.toLong())

                    val writeResults = writeResponse.results!!
                    writes.forEachIndexed { idx, entry ->
                        val sc = writeResults[idx]
                        results[entry.index] = JsonObject()
                            .put("nodeId", entry.nodeIdStr)
                            .put("status", sc.value)
                            .put("timestamp", Instant.now().toString())
                    }
                }

                // Execute reads
                if (reads.isNotEmpty()) {
                    val readValueIds = reads.map { entry ->
                        ReadValueId(entry.nodeId, Unsigned.uint(13), null, QualifiedName.NULL_VALUE)
                    }
                    val readResponse = client!!.readAsync(0.0, TimestampsToReturn.Both, readValueIds)
                        .get(timeout, TimeUnit.MILLISECONDS)

                    val readResults = readResponse.results!!
                    reads.forEachIndexed { idx, entry ->
                        val dv = readResults[idx]
                        val sc = dv.statusCode
                        val value = dv.value.value
                        val ts = dv.sourceTime?.javaInstant ?: Instant.now()
                        val r = JsonObject()
                            .put("nodeId", entry.nodeIdStr)
                            .put("status", sc.value)
                            .put("timestamp", ts.toString())
                        when (value) {
                            null -> r.putNull("value")
                            is Boolean -> r.put("value", value)
                            is Byte -> r.put("value", value.toInt())
                            is Short -> r.put("value", value.toInt())
                            is Int -> r.put("value", value)
                            is Long -> r.put("value", value)
                            is Float -> r.put("value", value.toDouble())
                            is Double -> r.put("value", value)
                            is String -> r.put("value", value)
                            is UByte -> r.put("value", value.toInt())
                            is UShort -> r.put("value", value.toInt())
                            is UInteger -> r.put("value", value.toLong())
                            is ULong -> r.put("value", value.toLong())
                            else -> r.put("value", value.toString())
                        }
                        results[entry.index] = r
                    }
                }

                logger.fine { "OPC UA batch: ${writes.size} writes, ${reads.size} reads" }

                if (isRequestResponse) {
                    val responseArray = JsonArray()
                    results.forEach { responseArray.add(it) }
                    publishResponse(originalTopic, responseArray.encode().toByteArray())
                }
            } catch (e: Exception) {
                logger.severe("OPC UA batch request failed: ${e.message}")
                if (isRequestResponse) {
                    publishErrorResponse(originalTopic, null, e.message ?: "Unknown error")
                }
            }
        }
    }

    private fun parseStatusCode(payload: JsonObject): StatusCode {
        if (payload.containsKey("status")) {
            val statusVal = payload.getValue("status")
            val sc = when (statusVal) {
                is Number -> StatusCode(statusVal.toLong())
                is String -> {
                    val statusStr = statusVal.uppercase()
                    when (statusStr) {
                        "GOOD" -> StatusCode.GOOD
                        "BAD" -> StatusCode(0x80000000L) // Bad
                        "UNCERTAIN" -> StatusCode(0x40000000L) // Uncertain
                        else -> {
                            try {
                                StatusCode(statusStr.toLong())
                            } catch (e: Exception) {
                                StatusCode.GOOD
                            }
                        }
                    }
                }
                else -> StatusCode.GOOD
            }
            logger.fine { "OPC UA parsed status: input=$statusVal (${statusVal?.javaClass?.name}), result=$sc" }
            return sc
        }
        if (payload.containsKey("statusCode")) {
            val codeVal = payload.getValue("statusCode")
            return when (codeVal) {
                is Number -> StatusCode(codeVal.toLong())
                is String -> {
                    try {
                        StatusCode(codeVal.toLong())
                    } catch (e: Exception) {
                        StatusCode.GOOD
                    }
                }
                else -> StatusCode.GOOD
            }
        }
        return StatusCode.GOOD
    }

    private fun readNodeDataType(nodeId: NodeId): String? {
        val cached = nodeDataTypeCache[nodeId]
        if (cached != null) return cached

        val c = client ?: throw Exception("OPC UA client not connected")
        val readValueId = ReadValueId(
            nodeId,
            Unsigned.uint(14), // AttributeId.DataType
            null,
            QualifiedName.NULL_VALUE
        )
        val readResponse = c.readAsync(0.0, TimestampsToReturn.Both, listOf(readValueId))
            .get(opcUaConfig.writeConfig.writeTimeout, TimeUnit.MILLISECONDS)
        val dataValue = readResponse.results?.getOrNull(0) ?: return null
        if (!dataValue.statusCode.isGood) return null
        val dataTypeNodeId = dataValue.value.value as? NodeId ?: return null
        val typeName = resolveDataTypeName(dataTypeNodeId)

        nodeDataTypeCache[nodeId] = typeName
        return typeName
    }

    private fun coerceToDouble(value: Any?): Double? {
        if (value == null) return null
        if (value is Number) return value.toDouble()
        if (value is Boolean) return if (value) 1.0 else 0.0
        val str = value.toString().trim()
        if (str.lowercase() == "true") return 1.0
        if (str.lowercase() == "false") return 0.0
        return str.toDoubleOrNull()
    }

    private fun convertJsonToVariant(value: Any?, dataTypeHint: String?): Variant {
        if (value == null) return Variant.NULL_VALUE

        // If explicit data type hint provided, use it
        if (dataTypeHint != null) {
            return when (dataTypeHint.lowercase()) {
                "boolean" -> Variant(value as? Boolean ?: (value.toString().lowercase() == "true" || value.toString() == "1"))
                "byte", "sbyte" -> {
                    val num = coerceToDouble(value)?.toInt()?.toByte()
                        ?: value.toString().toByte()
                    Variant(num)
                }
                "ubyte" -> {
                    val num = coerceToDouble(value)?.toInt()?.toShort()
                        ?: value.toString().toShort()
                    Variant(Unsigned.ubyte(num))
                }
                "int16" -> {
                    val num = coerceToDouble(value)?.toInt()?.toShort()
                        ?: value.toString().toShort()
                    Variant(num)
                }
                "uint16" -> {
                    val num = coerceToDouble(value)?.toInt()
                        ?: value.toString().toInt()
                    Variant(Unsigned.ushort(num))
                }
                "int32" -> {
                    val num = coerceToDouble(value)?.toInt()
                        ?: value.toString().toInt()
                    Variant(num)
                }
                "uint32" -> {
                    val num = coerceToDouble(value)?.toLong()
                        ?: value.toString().toLong()
                    Variant(Unsigned.uint(num))
                }
                "int64" -> {
                    val num = coerceToDouble(value)?.toLong()
                        ?: value.toString().toLong()
                    Variant(num)
                }
                "uint64" -> {
                    val num = coerceToDouble(value)?.toLong()
                        ?: value.toString().toLong()
                    Variant(Unsigned.ulong(num))
                }
                "float" -> {
                    val num = coerceToDouble(value)?.toFloat()
                        ?: value.toString().toFloat()
                    Variant(num)
                }
                "double" -> {
                    val num = coerceToDouble(value)
                        ?: value.toString().toDouble()
                    Variant(num)
                }
                "string" -> Variant(value.toString())
                else -> Variant(value.toString())
            }
        }

        // Infer type from JSON value
        return when (value) {
            is Boolean -> Variant(value)
            is Int -> Variant(value)
            is Long -> if (value in Int.MIN_VALUE..Int.MAX_VALUE) Variant(value.toInt()) else Variant(value)
            is Double -> Variant(value)
            is Float -> Variant(value.toDouble())
            is String -> Variant(value)
            is Number -> Variant(value.toDouble())
            else -> Variant(value.toString())
        }
    }

    private fun publishResponse(originalTopic: String, payload: ByteArray) {
        val writeConfig = opcUaConfig.writeConfig
        val namespace = deviceConfig.namespace
        val requestPrefix = "$namespace/${writeConfig.requestTopicPrefix}"
        val responsePrefix = "$namespace/${writeConfig.responseTopicPrefix}"

        val responseTopic = when {
            originalTopic.startsWith(requestPrefix) -> {
                originalTopic.replaceFirst(requestPrefix, responsePrefix)
            }
            originalTopic.startsWith("$namespace/path/") -> {
                originalTopic.replaceFirst("$namespace/path/", "$namespace/$responsePrefix/path/")
            }
            originalTopic.startsWith("$namespace/node/") -> {
                originalTopic.replaceFirst("$namespace/node/", "$namespace/$responsePrefix/node/")
            }
            originalTopic.startsWith("$namespace/") -> {
                originalTopic.replaceFirst("$namespace/", "$namespace/$responsePrefix/")
            }
            else -> {
                "$originalTopic/$responsePrefix"
            }
        }

        try {
            val sessionHandler = Monster.getSessionHandler()
            if (sessionHandler != null) {
                val responseMessage = BrokerMessage(
                    messageId = 0,
                    topicName = responseTopic,
                    payload = payload,
                    qosLevel = 0,
                    isRetain = false,
                    isDup = false,
                    isQueued = false,
                    clientId = "opcua-connector-${deviceConfig.name}",
                    senderId = deviceConfig.name
                )
                sessionHandler.publishMessage(responseMessage)
                logger.fine { "Published response to $responseTopic" }
            }
        } catch (e: Exception) {
            logger.severe("Error publishing response to $responseTopic: ${e.message}")
        }
    }

    private fun publishErrorResponse(originalTopic: String, nodeIdStr: String?, errorMessage: String) {
        val response = JsonObject()
            .put("status", "Bad")
            .put("error", errorMessage)
            .put("timestamp", Instant.now().toString())
        if (nodeIdStr != null) response.put("nodeId", nodeIdStr)

        publishResponse(originalTopic, response.encode().toByteArray())
    }
}