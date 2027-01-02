package at.rocworks.stores

import at.rocworks.stores.IDeviceConfigStore
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.DeviceConfigStorePostgres
import at.rocworks.stores.sqlite.DeviceConfigStoreSQLite
import at.rocworks.stores.sqlite.SQLiteDatabasePath
import at.rocworks.stores.cratedb.DeviceConfigStoreCrateDB
import at.rocworks.stores.mongodb.DeviceConfigStoreMongoDB

/**
 * Factory for creating DeviceConfigStore implementations
 */
object DeviceConfigStoreFactory {

    // Shared instance to avoid multiple instances being created by different extensions
    private var sharedInstance: IDeviceConfigStore? = null

    /**
     * Set the shared instance (called by Monster.kt)
     */
    fun setSharedInstance(store: IDeviceConfigStore?) {
        sharedInstance = store
    }

    /**
     * Get the shared instance if it exists
     */
    fun getSharedInstance(): IDeviceConfigStore? = sharedInstance

    /**
     * Create a DeviceConfigStore based on the config store type
     * (reuse the same database configuration as the config store)
     * If a shared instance already exists, returns that instead of creating a new one
     */
    fun create(storeType: String?, config: JsonObject, vertx: Vertx): IDeviceConfigStore? {
        // Return shared instance if available
        sharedInstance?.let { return it }
        val raw = createRaw(storeType, config, vertx) ?: return null
        // Only guard tree rows when the (opt-in) feature is enabled; otherwise no extra store queries
        val vtEnabled = config.getJsonObject("Features", io.vertx.core.json.JsonObject())
            .getBoolean(at.rocworks.Features.VirtualTopicTrees, false)
        return if (vtEnabled) at.rocworks.virtualtrees.GuardedDeviceConfigStore(raw) else raw
    }

    private fun createRaw(storeType: String?, config: JsonObject, vertx: Vertx): IDeviceConfigStore? {
        return when (storeType?.uppercase()) {
            "POSTGRES" -> {
                val postgresConfig = config.getJsonObject("Postgres")
                if (postgresConfig != null) {
                    val url = postgresConfig.getString("Url")
                    val user = postgresConfig.getString("User")
                    val pass = postgresConfig.getString("Pass")
                    val schema = postgresConfig.getString("Schema")
                    if (url != null && user != null && pass != null) {
                        DeviceConfigStorePostgres(vertx, url, user, pass, schema)
                    } else {
                        null
                    }
                } else {
                    null
                }
            }

            "MONSTERDB" -> {
                val access = MonsterDB.access(config)
                DeviceConfigStorePostgres(vertx, access.url, access.user, access.password, dialect = MonsterDB)
            }

            "CRATEDB" -> {
                val crateConfig = config.getJsonObject("CrateDB")
                if (crateConfig != null) {
                    val url = crateConfig.getString("Url")
                    val user = crateConfig.getString("User")
                    val pass = crateConfig.getString("Pass")
                    if (url != null && user != null && pass != null) {
                        DeviceConfigStoreCrateDB(vertx, url, user, pass)
                    } else {
                        null
                    }
                } else {
                    null
                }
            }

            "MONGODB" -> {
                val mongoConfig = config.getJsonObject("MongoDB")
                if (mongoConfig != null) {
                    val url = mongoConfig.getString("Url")
                    val database = mongoConfig.getString("Database")
                    if (url != null && database != null) {
                        DeviceConfigStoreMongoDB(url, database)
                    } else {
                        null
                    }
                } else {
                    null
                }
            }

            "SQLITE" -> {
                // Use main database file for device configs
                val dbPath = "${SQLiteDatabasePath.directory(config)}/monstermq.db"
                DeviceConfigStoreSQLite(vertx, dbPath)
            }

            else -> null
        }
    }
}