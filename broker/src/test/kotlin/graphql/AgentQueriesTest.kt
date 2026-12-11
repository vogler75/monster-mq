package at.rocworks.graphql

import at.rocworks.Features
import at.rocworks.Monster
import at.rocworks.stores.IDeviceConfigStore
import graphql.schema.DataFetchingEnvironment
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import org.junit.Assert.assertEquals
import org.junit.Test
import org.mockito.Mockito.mock

class AgentQueriesTest {
    @Test
    fun configuredProvidersRetainsNamesFilterAndOrder() {
        val config = JsonObject().put("GenAI", JsonObject().put("Providers", JsonObject()
            .put("OpenRouter", JsonObject())
            .put("custom", JsonObject())
            .put("AzureOpenAI", JsonObject())
            .put("openai", JsonObject())
            .put("OpenAI", JsonObject())))
        val resolver = AgentQueries(mock(Vertx::class.java), mock(IDeviceConfigStore::class.java), config)
        // The resolver is gated by flags normally initialized by full broker startup.
        val flags = Monster::class.java.getDeclaredField("enabledFeatures").apply { isAccessible = true }
        val previous = Monster.getEnabledFeatures()
        try {
            flags.set(null, previous + Features.Agents)
            assertEquals(listOf("openrouter", "azure-openai", "openai"),
                resolver.configuredProviders().get(mock(DataFetchingEnvironment::class.java)))
        } finally {
            flags.set(null, previous)
        }
    }
}
