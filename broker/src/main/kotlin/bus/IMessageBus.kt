package at.rocworks.bus

import at.rocworks.data.BrokerMessage
import io.vertx.core.Future

interface IMessageBus {
    fun subscribeToMessageBus(callback: (BrokerMessage)->Unit): Future<Void>
    /** @param onSent called on any thread after the transport has taken the message; not if it is filtered out or dropped */
    fun publishMessageToBus(message: BrokerMessage, onSent: () -> Unit = {})
    val isExternalTransport: Boolean
        get() = false
    /** Sends the messages that are still waiting when the broker stops. Can block for some seconds. */
    fun close() {}
    /** Recognizes the copies of a message, if the bus can deliver one that arrives on another link too. */
    val copies: MessageCopies?
        get() = null
    /** The filters of the topics that the bus exchanges with other brokers. Single ones can be excluded, see [isFederated]. */
    val federatedFilters: List<String>
        get() = emptyList()
    /** Whether the bus exchanges the messages of this topic with other brokers. */
    fun isFederated(topicName: String): Boolean = true
    /** Whether so many messages are waiting that further ones could push out others. */
    val isCongested: Boolean
        get() = false
}