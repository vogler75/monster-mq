package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import io.vertx.core.Future

interface IMessageBus {
    fun subscribeToMessageBus(callback: (BrokerMessage)->Unit): Future<Void>
    /** @param onSent called on any thread after the transport has taken the message; not if it is filtered out or dropped */
    fun publishMessageToBus(message: BrokerMessage, onSent: () -> Unit = {})
    val isExternalTransport: Boolean
        get() = false
    fun rememberMessageUuid(messageUuid: String): Boolean = true
}