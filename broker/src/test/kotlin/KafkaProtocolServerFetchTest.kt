package at.rocworks

import at.rocworks.auth.UserManager
import at.rocworks.data.BrokerMessage
import at.rocworks.extensions.KafkaProtocolServer
import at.rocworks.handlers.SessionHandler
import at.rocworks.stores.IKafkaQueueStore
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.After
import org.junit.Assert.*
import org.junit.Before
import org.junit.Test
import org.mockito.Mockito
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.ServerSocket
import java.net.Socket
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.TimeUnit
import java.util.zip.CRC32

class KafkaProtocolServerFetchTest {

    private lateinit var vertx: Vertx
    private var port: Int = 0

    private val ts1 = 1700000123456L
    private val ts2 = 1700000999888L
    private val topic = "sensors/temp"
    private val payload1 = """{"value":21.5}""".toByteArray(StandardCharsets.UTF_8)
    private val payload2 = """{"value":22.0}""".toByteArray(StandardCharsets.UTF_8)

    private val storedRecords: List<Pair<Long, BrokerMessage>> = listOf(
        0L to BrokerMessage(
            messageUuid = "uuid-1",
            messageId = 0,
            topicName = topic,
            payload = payload1,
            qosLevel = 1,
            isRetain = false,
            isDup = false,
            isQueued = true,
            clientId = "pub-1",
            time = Instant.ofEpochMilli(ts1)
        ),
        1L to BrokerMessage(
            messageUuid = "uuid-2",
            messageId = 0,
            topicName = topic,
            payload = payload2,
            qosLevel = 1,
            isRetain = false,
            isDup = false,
            isQueued = true,
            clientId = "pub-1",
            time = Instant.ofEpochMilli(ts2)
        )
    )

    @Before
    fun setUp() {
        vertx = Vertx.vertx()
        port = ServerSocket(0).use { it.localPort }

        val userManager = Mockito.mock(UserManager::class.java) { inv ->
            when (inv.method.name) {
                "isUserManagementEnabled" -> false
                else -> Mockito.RETURNS_DEFAULTS.answer(inv)
            }
        }
        val sessionHandler = Mockito.mock(SessionHandler::class.java)

        val kafkaStore = object : IKafkaQueueStore {
            override fun enqueue(messages: List<BrokerMessage>): Future<Void> = Future.succeededFuture()
            override fun fetch(topic: String, startOffset: Long, limit: Int): Future<List<Pair<Long, BrokerMessage>>> {
                return Future.succeededFuture(
                    storedRecords.filter { it.first >= startOffset }.take(limit)
                )
            }
            override fun getOffset(groupId: String, topic: String, partition: Int): Future<Long?> = Future.succeededFuture(null)
            override fun commitOffset(groupId: String, topic: String, partition: Int, offset: Long): Future<Void> = Future.succeededFuture()
            override fun getLatestOffset(topic: String): Future<Long> = Future.succeededFuture(1L)
            override fun getEarliestOffset(topic: String): Future<Long> = Future.succeededFuture(0L)
            override fun pruneExpired(olderThanMs: Long): Future<Int> = Future.succeededFuture(0)
        }

        val config = JsonObject().put(
            "KafkaServer",
            JsonObject()
                .put("host", "127.0.0.1")
                .put("port", port)
                .put("streams", JsonArray())
        )

        val server = KafkaProtocolServer(config, kafkaStore, sessionHandler, userManager)
        vertx.deployVerticle(server).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS)
    }

    @After
    fun tearDown() {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS)
    }

    private fun buildFetchRequest(apiVersion: Int, correlationId: Int): ByteArray {
        val body = ByteArrayOutputStream()
        val out = DataOutputStream(body)

        // Request header
        out.writeShort(1) // API key: Fetch
        out.writeShort(apiVersion)
        out.writeInt(correlationId)
        val clientId = "unit-test".toByteArray(StandardCharsets.UTF_8)
        out.writeShort(clientId.size)
        out.write(clientId)

        // Fetch request body
        out.writeInt(-1) // replica_id
        out.writeInt(0)  // max_wait_ms
        out.writeInt(1)  // min_bytes
        if (apiVersion >= 3) {
            out.writeInt(1024 * 1024) // max_bytes
        }
        if (apiVersion >= 4) {
            out.writeByte(0) // isolation_level
        }
        if (apiVersion >= 7) {
            out.writeInt(0)  // session_id
            out.writeInt(-1) // session_epoch
        }

        // topics array (1 topic)
        out.writeInt(1)
        val topicBytes = topic.toByteArray(StandardCharsets.UTF_8)
        out.writeShort(topicBytes.size)
        out.write(topicBytes)

        // partitions array (1 partition)
        out.writeInt(1)
        out.writeInt(0) // partition 0
        if (apiVersion >= 9) {
            out.writeInt(-1) // current_leader_epoch
        }
        out.writeLong(0L) // fetch_offset
        if (apiVersion >= 5) {
            out.writeLong(-1L) // log_start_offset
        }
        out.writeInt(1024 * 1024) // partition_max_bytes

        if (apiVersion >= 7) {
            out.writeInt(0) // forgotten_topics_data count
        }

        val payload = body.toByteArray()
        val framed = ByteBuffer.allocate(4 + payload.size)
        framed.putInt(payload.size)
        framed.put(payload)
        return framed.array()
    }

    private fun sendAndReceive(request: ByteArray): ByteBuffer {
        Socket("127.0.0.1", port).use { socket ->
            socket.soTimeout = 5000
            socket.getOutputStream().write(request)
            socket.getOutputStream().flush()
            val input = DataInputStream(socket.getInputStream())
            val length = input.readInt()
            val data = ByteArray(length)
            input.readFully(data)
            return ByteBuffer.wrap(data)
        }
    }

    private fun extractRecordSet(buf: ByteBuffer, apiVersion: Int, expectedCorrId: Int): ByteArray {
        assertEquals(expectedCorrId, buf.int)
        if (apiVersion >= 1) {
            assertEquals(0, buf.int) // throttle_time_ms
        }
        if (apiVersion >= 7) {
            assertEquals(0.toShort(), buf.short) // error_code
            assertEquals(0, buf.int)             // session_id
        }
        assertEquals(1, buf.int) // topics count
        val topicLen = buf.short.toInt()
        val topicBytes = ByteArray(topicLen)
        buf.get(topicBytes)
        assertEquals(topic, String(topicBytes, StandardCharsets.UTF_8))

        assertEquals(1, buf.int) // partitions count
        assertEquals(0, buf.int) // partition 0
        assertEquals(0.toShort(), buf.short) // error_code
        assertEquals(2L, buf.long) // high_watermark = latest (1) + 1

        if (apiVersion >= 4) {
            assertEquals(2L, buf.long) // last_stable_offset
        }
        if (apiVersion >= 5) {
            assertEquals(0L, buf.long) // log_start_offset
        }
        if (apiVersion >= 4) {
            assertEquals(0, buf.int) // aborted_transactions count
        }

        val recordSetSize = buf.int
        assertTrue("recordSetSize should be > 0", recordSetSize > 0)
        val recordSet = ByteArray(recordSetSize)
        buf.get(recordSet)
        assertEquals("No trailing unread bytes expected", 0, buf.remaining())
        return recordSet
    }

    private fun verifyMessageSetV0(recordSet: ByteArray) {
        val buf = ByteBuffer.wrap(recordSet)
        val expected = listOf(0L to payload1, 1L to payload2)
        for ((expectedOffset, expectedPayload) in expected) {
            assertEquals(expectedOffset, buf.long)
            val msgSize = buf.int
            val expectedKeyBytes = topic.toByteArray(StandardCharsets.UTF_8)
            assertEquals(4 + 1 + 1 + 4 + expectedKeyBytes.size + 4 + expectedPayload.size, msgSize)

            val crc = buf.int
            val bodyStart = buf.position()
            val bodyLen = msgSize - 4
            val bodyBytes = ByteArray(bodyLen)
            buf.get(bodyBytes)

            val crcCalc = CRC32()
            crcCalc.update(bodyBytes)
            assertEquals(crcCalc.value.toInt(), crc)

            val bodyBuf = ByteBuffer.wrap(bodyBytes)
            assertEquals(0.toByte(), bodyBuf.get()) // magic = 0
            assertEquals(0.toByte(), bodyBuf.get()) // attributes = 0

            val keyLen = bodyBuf.int
            val key = ByteArray(keyLen)
            bodyBuf.get(key)
            assertArrayEquals(expectedKeyBytes, key)

            val valLen = bodyBuf.int
            val value = ByteArray(valLen)
            bodyBuf.get(value)
            assertArrayEquals(expectedPayload, value)
            assertEquals(0, bodyBuf.remaining())
        }
        assertEquals(0, buf.remaining())
    }

    private fun verifyMessageSetV1(recordSet: ByteArray) {
        val buf = ByteBuffer.wrap(recordSet)
        val expected = listOf(
            Triple(0L, ts1, payload1),
            Triple(1L, ts2, payload2)
        )
        for ((expectedOffset, expectedTs, expectedPayload) in expected) {
            assertEquals(expectedOffset, buf.long)
            val msgSize = buf.int
            val expectedKeyBytes = topic.toByteArray(StandardCharsets.UTF_8)
            assertEquals(4 + 1 + 1 + 8 + 4 + expectedKeyBytes.size + 4 + expectedPayload.size, msgSize)

            val crc = buf.int
            val bodyLen = msgSize - 4
            val bodyBytes = ByteArray(bodyLen)
            buf.get(bodyBytes)

            val crcCalc = CRC32()
            crcCalc.update(bodyBytes)
            assertEquals(crcCalc.value.toInt(), crc)

            val bodyBuf = ByteBuffer.wrap(bodyBytes)
            assertEquals(1.toByte(), bodyBuf.get())    // magic = 1
            assertEquals(0x08.toByte(), bodyBuf.get()) // attributes = 0x08 (LogAppendTime)
            assertEquals(expectedTs, bodyBuf.long)     // arrival timestamp

            val keyLen = bodyBuf.int
            val key = ByteArray(keyLen)
            bodyBuf.get(key)
            assertArrayEquals(expectedKeyBytes, key)

            val valLen = bodyBuf.int
            val value = ByteArray(valLen)
            bodyBuf.get(value)
            assertArrayEquals(expectedPayload, value)
            assertEquals(0, bodyBuf.remaining())
        }
        assertEquals(0, buf.remaining())
    }

    @Test
    fun testFetchV0ReturnsMessageSetV0() {
        val resp = sendAndReceive(buildFetchRequest(apiVersion = 0, correlationId = 10))
        verifyMessageSetV0(extractRecordSet(resp, apiVersion = 0, expectedCorrId = 10))
    }

    @Test
    fun testFetchV1ReturnsMessageSetV0() {
        val resp = sendAndReceive(buildFetchRequest(apiVersion = 1, correlationId = 11))
        verifyMessageSetV0(extractRecordSet(resp, apiVersion = 1, expectedCorrId = 11))
    }

    @Test
    fun testFetchV2ReturnsMessageSetV1WithArrivalTimestamp() {
        val resp = sendAndReceive(buildFetchRequest(apiVersion = 2, correlationId = 12))
        verifyMessageSetV1(extractRecordSet(resp, apiVersion = 2, expectedCorrId = 12))
    }

    @Test
    fun testFetchV4ReturnsMessageSetV1WithArrivalTimestamp() {
        val resp = sendAndReceive(buildFetchRequest(apiVersion = 4, correlationId = 14))
        verifyMessageSetV1(extractRecordSet(resp, apiVersion = 4, expectedCorrId = 14))
    }

    @Test
    fun testFetchV7ReturnsMessageSetV1WithArrivalTimestamp() {
        val resp = sendAndReceive(buildFetchRequest(apiVersion = 7, correlationId = 17))
        verifyMessageSetV1(extractRecordSet(resp, apiVersion = 7, expectedCorrId = 17))
    }
}
