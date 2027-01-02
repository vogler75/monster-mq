package at.rocworks.peerlink

import at.rocworks.bus.IMessageBus
import at.rocworks.bus.MessageCopies
import at.rocworks.data.BrokerMessage
import at.rocworks.handlers.MessageHandler
import at.rocworks.handlers.SessionHandler
import at.rocworks.peerlink.core.IncludeExclude
import at.rocworks.peerlink.wire.*
import org.junit.Assert.*
import org.junit.Test
import org.mockito.Mockito
import java.time.Instant

class InjectorTest {

    @Test
    fun testPacerTokenBucket() {
        val pacer = Pacer(factor = 3.0, maxRate = 0.0)

        // With zero lag, limit should be 0 (no pacing)
        val rateZero = pacer.limit(0, 1000)
        assertEquals(0.0, rateZero, 0.001)

        // With lag exceeding threshold (1500 > 1000), limit is at least floor (1000)
        val rateLag = pacer.limit(1500, 1000)
        assertTrue(rateLag >= 1000.0)

        // Taking tokens when burst is available does not sleep
        val slept = pacer.take(100.0)
        assertFalse(slept)
    }

    @Test
    fun testRecordDropOnSizeLimit() {
        val sessionHandler = Mockito.mock(SessionHandler::class.java)
        val messageBus = TestMessageBus()

        val injector = Injector(
            sourceNodeId = "peer-src",
            sessionHandler = sessionHandler,
            messageBus = messageBus,
            filter = IncludeExclude.create(listOf("#"), emptyList()),
            hook = null,
            maxMessageSize = 50 // small limit
        )

        val rec = Record(
            topic = "test/large",
            payload = ByteArray(100) // exceeds 50
        )
        val buf = ByteArray(recordSize(rec))
        encodeRecord(buf, rec)

        val batch = Batch(
            header = BatchHeader(baseOffset = 1L, count = 1, recordsBytes = buf.size),
            records = buf
        )
        val batchIn = BatchIn(batch, System.currentTimeMillis())
        val ac = ApplyContext(epoch = 1L)

        injector.applyBatch(ac, batchIn)

        // Should have been dropped due to size
        assertEquals(1, injector.dropped[DROP_SIZE].sum())
        assertEquals(0, injector.injected.sum())
    }

    @Test
    fun testRetainedSnapshotFillSkipping() {
        val messageHandler = Mockito.mock(MessageHandler::class.java)
        val sessionHandler = Mockito.mock(SessionHandler::class.java) { invocation ->
            if (invocation.method.name == "getMessageHandler") messageHandler
            else Mockito.RETURNS_DEFAULTS.answer(invocation)
        }
        val messageBus = TestMessageBus()

        val testStore = TestMessageStore()
        testStore.store["retained/topic"] = BrokerMessage(
            topicName = "retained/topic",
            payload = "old".toByteArray(),
            qosLevel = 0,
            isRetain = true,
            clientId = "c1"
        )
        Mockito.`when`(messageHandler.getRetainedStore()).thenReturn(testStore)

        val injector = Injector(
            sourceNodeId = "peer-src",
            sessionHandler = sessionHandler,
            messageBus = messageBus,
            filter = IncludeExclude.create(listOf("#"), emptyList()),
            hook = null,
            maxMessageSize = 1024
        )

        val rec = Record(
            flags = FlagSnapshot or FlagRetain,
            topic = "retained/topic",
            payload = "new".toByteArray()
        )
        val buf = ByteArray(recordSize(rec))
        encodeRecord(buf, rec)

        val batch = Batch(
            header = BatchHeader(flags = BatchFlagSnapshot, baseOffset = 0L, count = 1, recordsBytes = buf.size),
            records = buf
        )
        val batchIn = BatchIn(batch, System.currentTimeMillis())
        val ac = ApplyContext(epoch = 1L, mode = SNAP_FILL)

        injector.applyBatch(ac, batchIn)

        // In SNAP_FILL mode, existing retained topic should be skipped
        assertEquals(1, injector.snapSkipped.sum())
        assertEquals(0, injector.injected.sum())
    }

    private val published = mutableListOf<BrokerMessage>()
    private val passedOn = mutableListOf<String>()

    private fun injector(messageBus: IMessageBus = TestMessageBus()) = Injector(
        sourceNodeId = "peer-src",
        sessionHandler = Mockito.mock(SessionHandler::class.java) { call ->
            when (call.method.name) {
                "publishMessage" -> published.add(call.getArgument(0))
                "publishToExternalBus" -> passedOn.add(call.getArgument<BrokerMessage>(0).topicName)
            }
            Mockito.RETURNS_DEFAULTS.answer(call)
        },
        messageBus = messageBus,
        filter = IncludeExclude.create(listOf("#"), emptyList()),
        hook = null
    )

    private fun Injector.apply(record: Record, offset: Long = 1L, ageMs: Long = 0L) {
        val buf = ByteArray(recordSize(record)).also { encodeRecord(it, record) }
        val header = BatchHeader(baseOffset = offset, count = 1, recordsBytes = buf.size, sourceMonoMs = record.captureMonoMs + ageMs)
        applyBatch(ApplyContext(epoch = 1L), BatchIn(Batch(header, buf), System.currentTimeMillis()))
    }

    @Test
    fun `a replica has the exact time of its publisher`() {
        val injector = injector()
        val now = System.currentTimeMillis()
        // The archives keep only one message for each topic and time
        val times = (1..3).map { Instant.ofEpochMilli(now / 1_000 * 1_000 - 101).plusNanos(it * 1_000L) }
        times.forEach {
            injector.apply(Record(topic = "t", publishWallNs = it.epochSecond * 1_000_000_000L + it.nano), ageMs = now - it.toEpochMilli() - 50)
        }
        assertEquals(times, published.map { it.time })
        // If the clocks are different, the message must nevertheless not expire too early or too late
        listOf(-3_600_000L, 3_600_000L).forEach { difference ->
            injector.apply(Record(topic = "t", publishWallNs = (now + difference) * 1_000_000), ageMs = 2_000)
            assertEquals(2_000.0, (System.currentTimeMillis() - published.last().time.toEpochMilli()).toDouble(), 500.0)
        }
    }

    @Test
    fun `a message can have very many user properties`() {
        val properties = List(200_000) { UserProp("key$it", "v") }
        val injector = injector()
        val start = System.nanoTime()
        injector.apply(Record(topic = "t", user = properties))
        val ms = (System.nanoTime() - start) / 1_000_000
        assertEquals(properties.map { it.key to it.value }, published.single().userProperties)
        assertTrue("$ms ms", ms < 2_000)
    }

    @Test
    fun `known messages do not push out new ones on the way to Zenoh`() {
        val bus = object : IMessageBus by TestMessageBus() {
            override val copies = MessageCopies("b")
            override var isCongested = false
        }
        val injector = injector(bus)
        // The brokers behind Zenoh may get no other copy
        repeat(2) { injector.apply(Record(topic = "x"), offset = 1) }
        assertEquals(listOf("x", "x"), passedOn)

        bus.isCongested = true
        injector.apply(Record(topic = "x"), offset = 1)
        injector.apply(Record(topic = "y"), offset = 2)
        assertEquals(listOf("x", "x", "y"), passedOn)
        assertEquals(listOf("x", "y"), published.map { it.topicName })
    }
}
