package at.rocworks.stores

import at.rocworks.data.BrokerMessage
import at.rocworks.data.MqttSubscription
import io.vertx.core.json.JsonObject

enum class SessionStoreType {
    MEMORY,
    POSTGRES,
    MONGODB,
    SQLITE,
    MONSTERDB
}

/** Entry of the client information: seconds to wait before the last will is published. */
const val WILL_DELAY = "willDelayInterval"

interface ISessionStoreSync {
    fun getType(): SessionStoreType

    fun iterateOfflineClients(callback: (clientId: String) -> Unit)
    /** Throws an exception if the clients cannot be read. */
    fun iterateConnectedClients(callback: (clientId: String, nodeId: String) -> Unit)
    fun iterateAllSessions(callback: (clientId: String, nodeId: String, connected: Boolean, cleanSession: Boolean) -> Unit)
    /** The clients connected to a node, with their last will, if they have one, and its delay in seconds. */
    fun iterateNodeClients(nodeId: String, callback: (clientId: String, cleanSession: Boolean, lastWill: BrokerMessage?, willDelay: Long) -> Unit)
    fun iterateSubscriptions(callback: (topic: String, clientId: String, qos: Int, noLocal: Boolean, retainHandling: Int, retainAsPublished: Boolean, subscriptionId: Int) -> Unit)

    /** Throws an exception if the session cannot be stored, like [setLastWill]. */
    fun setClient(clientId: String, nodeId: String, cleanSession: Boolean, connected: Boolean, information: JsonObject)
    /** Changes the last will of an existing session. Its delay is part of the client information, see [WILL_DELAY]. */
    fun setLastWill(clientId: String, message: BrokerMessage?)

    /** Only for a session of this node, the client can have connected to another node in the meantime. */
    fun setConnected(clientId: String, nodeId: String, connected: Boolean)
    fun isConnected(clientId: String): Boolean
    fun isPresent(clientId: String): Boolean

    fun addSubscriptions(subscriptions: List<MqttSubscription>)
    fun delSubscriptions(subscriptions: List<MqttSubscription>)
    fun delClient(clientId: String, callback: (MqttSubscription) -> Unit)

    /**
     * End the sessions of clients whose node has failed: clean sessions are deleted with their
     * subscriptions, the others become offline. A session that belongs to another node by now stays.
     * Throws an exception if that was not possible for all of them, and can be called again then.
     */
    fun endNodeSessions(nodeId: String, clientIds: List<String>)

    fun purgeSessions()
}
