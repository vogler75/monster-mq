package at.rocworks

import at.rocworks.cluster.DataReplicator
import at.rocworks.cluster.SetMapReplicator
import io.vertx.core.Vertx
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Before
import org.junit.Test
import java.util.concurrent.TimeUnit

/**
 * The event bus delivers the replication events of a node to the node itself as well. An event that
 * arrives after a newer change must not undo it, not even until the event of the newer change arrives.
 */
class ReplicatorOwnEventsTest {
    private lateinit var vertx: Vertx

    @Before
    fun setUp() {
        vertx = Vertx.vertx()
    }

    @After
    fun tearDown() {
        vertx.close().toCompletionStage().toCompletableFuture().get(20, TimeUnit.SECONDS)
    }

    /** Runs [changes] many times and counts how often [isRight] is false at some time after it. */
    private fun assertAlwaysRight(changes: (Int) -> Unit, isRight: (Int) -> Boolean) {
        var wrong = 0
        repeat(3000) { i ->
            changes(i)
            val end = System.nanoTime() + 300_000
            var right = true
            while (System.nanoTime() < end) right = right && isRight(i)
            if (!right) wrong++
        }
        assertEquals("Newer changes that were undone", 0, wrong)
        Thread.sleep(200)
        assertEquals("Wrong in the end", 0, (0 until 3000).count { !isRight(it) })
    }

    @Test
    fun routeStaysRemoved() {
        val topics = SetMapReplicator(vertx, "test.own.removed")
        assertAlwaysRight({ topics.addToSet("a/$it/+", "node1"); topics.removeFromSet("a/$it/+", "node1") }) {
            topics.findValuesMatchingTopic("a/$it/b").isEmpty() && topics.getSet("a/$it/+") == null
        }
    }

    @Test
    fun routeStaysWhenItIsAddedAgain() {
        val topics = SetMapReplicator(vertx, "test.own.added")
        assertAlwaysRight({
            topics.addToSet("a/$it/+", "node1"); topics.removeFromSet("a/$it/+", "node1"); topics.addToSet("a/$it/+", "node1")
        }) { topics.findValuesMatchingTopic("a/$it/b") == setOf("node1") }
    }

    @Test
    fun valueStaysRemovedOrReplaced() {
        val clients = DataReplicator<String>(vertx, "test.own.clients")
        assertAlwaysRight({
            clients.put("removed$it", "node1"); clients.remove("removed$it")
            clients.put("again$it", "node1"); clients.remove("again$it"); clients.put("again$it", "node2")
        }) { !clients.containsKey("removed$it") && clients.get("again$it") == "node2" }
    }

    @Test
    fun changesReachTheOtherNodes() {
        val topics = List(2) { SetMapReplicator(vertx, "test.own.topics") }
        val clients = List(2) { DataReplicator<String>(vertx, "test.own.nodes") }
        repeat(200) {
            topics[0].addToSet("t/$it", "node1"); topics[0].addToSet("t/$it", "node2"); topics[0].removeFromSet("t/$it", "node1")
            clients[0].put("c$it", "node1"); clients[0].put("c$it", "node2")
            clients[0].put("d$it", "node1"); clients[0].remove("d$it")
        }
        clients[0].putAll(mapOf("e" to "node1", "f" to "node2"))
        Thread.sleep(500)
        topics.forEach { node -> repeat(200) { assertEquals(setOf("node2"), node.getSet("t/$it")) } }
        clients.forEach { assertEquals(202, it.size()) }
        // A change of the other node is not an own event
        topics[1].removeKey("t/0")
        clients[1].put("c0", "node3")
        Thread.sleep(300)
        topics.forEach { assertEquals(null, it.getSet("t/0")) }
        clients.forEach { assertEquals("node3", it.get("c0")) }
    }
}
