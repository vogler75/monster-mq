package at.rocworks

import at.rocworks.data.TopicIndexExact
import at.rocworks.data.TopicIndexWildcard
import org.junit.Assert.assertEquals
import org.junit.Test
import java.util.Collections
import java.util.concurrent.CyclicBarrier
import kotlin.concurrent.thread

/** One client leaves a topic while another one subscribes to it and messages are routed. */
class TopicIndexConcurrencyTest {
    private fun assertNewSubscriptionStays(
        add: (Int, String) -> Unit, remove: (Int, String) -> Unit, find: (Int) -> List<Pair<String, Int>>
    ) {
        val rounds = 20_000
        val barrier = CyclicBarrier(4)
        val errors = Collections.synchronizedList(ArrayList<Throwable>())
        fun worker(action: (Int) -> Unit) = thread {
            repeat(rounds) { i ->
                barrier.await()
                try { action(i) } catch (e: Throwable) { errors.add(e) }
                barrier.await()
            }
        }
        val workers = listOf(worker { remove(it, "old") }, worker { add(it, "new") }, worker { i -> repeat(5) { find(i) } })
        var lost = 0
        repeat(rounds) { i ->
            add(i, "old")
            barrier.await() // All three start at once
            barrier.await() // and have finished
            if (find(i) != listOf(Pair("new", 1))) lost++
            remove(i, "new")
        }
        workers.forEach { it.join() }
        assertEquals("Errors while routing", emptyList<Throwable>(), errors.take(3))
        assertEquals("Lost subscriptions", 0, lost)
    }

    @Test
    fun exactTopic() {
        val index = TopicIndexExact()
        assertNewSubscriptionStays({ i, c -> index.add("a/$i", c, 1) }, { i, c -> index.remove("a/$i", c) }) { index.findSubscribers("a/$it") }
    }

    @Test
    fun wildcardTopic() {
        val index = TopicIndexWildcard()
        assertNewSubscriptionStays({ i, c -> index.add("$i/a/+", c, 1) }, { i, c -> index.remove("$i/a/+", c) }) { index.findMatchingSubscribers("$it/a/b") }
    }
}
