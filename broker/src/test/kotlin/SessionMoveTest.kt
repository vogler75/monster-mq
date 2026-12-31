package at.rocworks

import at.rocworks.cluster.DataReplicator
import at.rocworks.data.SubscriptionManager
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test

/** What the session handler needs to move the topics of a persistent client to another node. */
class SessionMoveTest {
    private lateinit var vertx: Vertx

    @Before
    fun setUp() {
        vertx = Vertx.vertx()
    }

    @After
    fun tearDown() {
        vertx.close()
    }

    @Test
    fun testSubscriptionsOfOneClient() {
        val subscriptions = SubscriptionManager()
        subscriptions.subscribe("mover", "a/b", 1)
        subscriptions.subscribe("mover", "a/+/c", 2)
        subscriptions.subscribe("mover", "x/#", 0, noLocal = true)
        subscriptions.subscribe("other", "o/#", 1)

        assertEquals(setOf("a/b", "a/+/c", "x/#"), subscriptions.getSubscriptions("mover"))
        assertTrue(subscriptions.getSubscriptions("nobody").isEmpty())

        subscriptions.unsubscribe("mover", "a/+/c")
        assertEquals(setOf("a/b", "x/#"), subscriptions.getSubscriptions("mover"))

        subscriptions.disconnectClient("mover")
        assertTrue(subscriptions.getSubscriptions("mover").isEmpty())
        assertEquals(setOf("o/#"), subscriptions.getSubscriptions("other"))
    }

    @Test
    fun testLoadedValueDoesNotReplaceReplicatedValue() {
        val nodes = DataReplicator<String>(vertx, "test.session.move")
        nodes.put("mover", "node2")
        nodes.putLoaded("mover", "node1")
        nodes.putLoaded("other", "node1")

        assertEquals("node2", nodes.get("mover"))
        assertEquals("node1", nodes.get("other"))
    }
}
