package at.rocworks.stores

import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.postgres.MetricsStorePostgres
import at.rocworks.stores.cratedb.MetricsStoreCrateDB
import at.rocworks.stores.memory.MetricsStoreMemory
import at.rocworks.stores.memory.MetricsStoreNone
import at.rocworks.stores.mongodb.MetricsStoreMongoDB
import at.rocworks.stores.sqlite.MetricsStoreSQLite
import at.rocworks.stores.sqlite.SQLiteDatabasePath
import io.vertx.core.json.JsonObject

object MetricsStoreFactory {

    fun create(
        metricsStoreType: MetricsStoreType,
        config: JsonObject,
        storeName: String = "metrics",
        maxHistoryRows: Int = 3600
    ): IMetricsStoreAsync {
        return when (metricsStoreType) {
            MetricsStoreType.MEMORY -> MetricsStoreMemory(
                name = storeName,
                maxHistoryRows = maxHistoryRows
            )
            MetricsStoreType.NONE -> MetricsStoreNone(
                name = storeName
            )
            MetricsStoreType.POSTGRES -> {
                val postgresConfig = config.getJsonObject("Postgres")
                    ?: throw IllegalArgumentException("PostgreSQL configuration not found")
                MetricsStorePostgres(
                    name = storeName,
                    url = postgresConfig.getString("Url"),
                    username = postgresConfig.getString("User"),
                    password = postgresConfig.getString("Pass"),
                    schema = postgresConfig.getString("Schema")
                )
            }
            MetricsStoreType.MONSTERDB -> {
                val access = MonsterDB.access(config)
                MetricsStorePostgres(storeName, access.url, access.user, access.password, dialect = MonsterDB)
            }
            MetricsStoreType.CRATEDB -> {
                val crateDbConfig = config.getJsonObject("CrateDB")
                    ?: throw IllegalArgumentException("CrateDB configuration not found")
                MetricsStoreCrateDB(
                    name = storeName,
                    url = crateDbConfig.getString("Url"),
                    username = crateDbConfig.getString("User"),
                    password = crateDbConfig.getString("Pass")
                )
            }
            MetricsStoreType.MONGODB -> {
                val mongoDbConfig = config.getJsonObject("MongoDB")
                    ?: throw IllegalArgumentException("MongoDB configuration not found")
                MetricsStoreMongoDB(
                    name = storeName,
                    connectionString = mongoDbConfig.getString("Url"),
                    databaseName = mongoDbConfig.getString("Database")
                )
            }
            MetricsStoreType.SQLITE -> {
                val dbPath = "${SQLiteDatabasePath.directory(config)}/monstermq.db"
                MetricsStoreSQLite(
                    name = storeName,
                    dbPath = dbPath
                )
            }
        }
    }

    fun createFromConfig(
        config: JsonObject,
        storeName: String = "metrics"
    ): IMetricsStoreAsync? {
        val metricsConfig = config.getJsonObject("Metrics", JsonObject())
        val legacyMetricsStoreConfig = config.getJsonObject("MetricsStore", JsonObject())
        val typeString = metricsConfig.getString("StoreType") ?: legacyMetricsStoreConfig.getString("Type")
        val maxHistoryRows = metricsConfig.getInteger("MaxHistoryRows", 3600)

        if (typeString.isNullOrEmpty()) {
            // Auto-detect based on available database configurations
            return when {
                config.containsKey("Postgres") -> {
                    create(MetricsStoreType.POSTGRES, config, storeName, maxHistoryRows)
                }
                config.containsKey("CrateDB") -> {
                    create(MetricsStoreType.CRATEDB, config, storeName, maxHistoryRows)
                }
                config.containsKey("MongoDB") -> {
                    create(MetricsStoreType.MONGODB, config, storeName, maxHistoryRows)
                }
                config.containsKey("SQLite") -> {
                    create(MetricsStoreType.SQLITE, config, storeName, maxHistoryRows)
                }
                else -> null
            }
        }

        val type = try {
            MetricsStoreType.valueOf(typeString.uppercase())
        } catch (e: IllegalArgumentException) {
            throw IllegalArgumentException("Invalid metrics store type: $typeString. Valid types: ${MetricsStoreType.values().joinToString()}")
        }

        return create(type, config, storeName, maxHistoryRows)
    }
}
