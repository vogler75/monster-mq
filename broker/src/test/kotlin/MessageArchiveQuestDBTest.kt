package at.rocworks

import at.rocworks.data.BrokerMessage
import at.rocworks.stores.questdb.MessageArchiveQuestDB
import io.questdb.client.QuestDB
import io.questdb.client.Sender
import io.questdb.client.cutlass.line.LineSenderException
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test
import org.mockito.Mockito
import java.net.ServerSocket

class MessageArchiveQuestDBTest {
    @Test
    fun `messages that QuestDB did not take are reported as an error`() {
        val unusedPort = ServerSocket(0).use { it.localPort }
        val archive = MessageArchiveQuestDB("Test", "ws::addr=127.0.0.1:$unusedPort;")
        val message = BrokerMessage(topicName = "test", payload = "1".toByteArray(), qosLevel = 0, isRetain = false, clientId = "client")
        try {
            assertThrows(Exception::class.java) { archive.addHistory(listOf(message)) }
        } finally {
            archive.stopStore()
        }
    }

    @Test
    fun `only the message that is too large for QuestDB is dropped`() {
        val stored = mutableListOf<String>()
        var error = "row too large for server batch cap [rowBytes=5592493, serverMaxBatchSize=2097138]"
        val client = Mockito.mock(QuestDB::class.java) { borrow ->
            check(borrow.method.name == "borrowSender")
            val rows = mutableListOf<String>()
            Mockito.mock(Sender::class.java) { call ->
                when (call.method.name) {
                    "symbol" -> { if (call.getArgument<String>(0) == "topic") rows += call.getArgument<String>(1); call.mock }
                    "at" -> { if (rows.last() == "large") throw LineSenderException(error); null }
                    "flush" -> { stored += rows; null }
                    "close" -> null
                    else -> call.mock
                }
            }
        }
        val archive = MessageArchiveQuestDB("Test", "ws::addr=127.0.0.1:1;")
        MessageArchiveQuestDB::class.java.getDeclaredField("questDbClient").apply { isAccessible = true }.set(archive, client)
        fun message(topic: String) = BrokerMessage(topicName = topic, payload = "1".toByteArray(), qosLevel = 0, isRetain = false, clientId = "client")

        archive.addHistory(listOf("a", "b", "large", "c", "d").map(::message))
        assertEquals(listOf("a", "b", "c", "d"), stored)

        error = "connection lost" // Concerns all messages, so they are written again
        assertThrows(LineSenderException::class.java) { archive.addHistory(listOf("e", "large").map(::message)) }
    }
}
