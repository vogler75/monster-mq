package at.rocworks.agents

import dev.langchain4j.data.embedding.Embedding
import dev.langchain4j.data.segment.TextSegment
import dev.langchain4j.model.embedding.EmbeddingModel
import dev.langchain4j.model.output.Response
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.Assert.*
import org.junit.Test

class AgentRagIndexTest {
    @Test
    fun refreshEmbedsOnlyChangedBucketsAndDropsExpiredHistory() {
        val embedded = mutableListOf<TextSegment>()
        val model = object : EmbeddingModel {
            override fun embedAll(textSegments: List<TextSegment>): Response<List<Embedding>> {
                embedded.addAll(textSegments)
                return Response.from(textSegments.map {
                    Embedding.from(if (it.text() == "irrelevant") floatArrayOf(0f, 1f) else floatArrayOf(1f, 0f))
                })
            }
        }
        val index = AgentRagIndex("test", model, AgentConfig())
        fun row(timestamp: Long, value: String) = JsonObject().put("timestamp", timestamp).put("payload", value)
        val firstBucket = row(10_000, "oldest")
        val closed = List(25) { row(300_000 + it * 1000L, "closed $it") }
        val open = row(601_000, "open")
        fun indexRows(rows: List<JsonObject>) = index.refresh { index.historyDocuments("test", JsonArray(rows)) }
        indexRows(listOf(open) + closed.reversed() + listOf(firstBucket))
        assertEquals(4, embedded.size)
        embedded.clear()

        indexRows(listOf(row(602_000, "new sample"), open) + closed.reversed())
        assertEquals(3, index.size())
        assertEquals(1, embedded.size)
        assertTrue("new sample" in embedded.single().text())
        assertTrue(index.search("relevant", 10).none { "oldest" in it.text })
        assertTrue(index.search("irrelevant", 10).isEmpty())
    }

    @Test
    fun quotesJsonNewlinesAndTopicInHistoryCsv() {
        val rows = JsonArray().add(JsonObject().put("topic", "line,one").put("timestamp", 0L)
            .put("payload", JsonObject().put("a", 1).put("b", 2)))
            .add(JsonObject().put("topic", "line,two").put("timestamp", 1L).put("payload", "a\r\n\"b\""))
        assertEquals("topic,time,value\n\"line,one\",1970-01-01T00:00:00Z,\"{\"\"a\"\":1,\"\"b\"\":2}\"" +
            "\n\"line,two\",1970-01-01T00:00:00.001Z,\"a\r\n\"\"b\"\"\"", historyToCsv(rows))
        val index = AgentRagIndex("test", org.mockito.Mockito.mock(EmbeddingModel::class.java), AgentConfig())
        val text = index.historyDocuments("test", rows).values.single().text()
        assertTrue(text.contains("\"{\"\"a\"\":1,\"\"b\"\":2}\",0,\"line,one\""))
        assertTrue(text.contains("\"a\r\n\"\"b\"\"\",1,\"line,two\""))
    }
}
