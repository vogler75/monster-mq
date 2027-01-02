package at.rocworks.stores

import at.rocworks.stores.postgres.ArchiveConfigStorePostgres
import at.rocworks.stores.mongodb.ArchiveConfigStoreMongoDB
import at.rocworks.stores.cratedb.ArchiveConfigStoreCrateDB
import at.rocworks.stores.monsterdb.MonsterDB
import at.rocworks.stores.sqlite.ArchiveConfigStoreSQLite
import at.rocworks.stores.sqlite.SQLiteDatabasePath
import io.vertx.core.json.JsonObject

object ArchiveConfigStoreFactory {

    fun createConfigStore(config: JsonObject, storeType: String?): IArchiveConfigStore? {
        return when (storeType?.uppercase()) {
            "POSTGRES" -> {
                val postgresConfig = config.getJsonObject("Postgres")
                if (postgresConfig != null) {
                    val url = postgresConfig.getString("Url")
                    val user = postgresConfig.getString("User")
                    val pass = postgresConfig.getString("Pass")
                    val schema = postgresConfig.getString("Schema")
                    if (url != null && user != null && pass != null) {
                        ArchiveConfigStorePostgres(url, user, pass, schema)
                    } else {
                        null
                    }
                } else {
                    null
                }
            }
            "MONSTERDB" -> {
                val access = MonsterDB.access(config)
                ArchiveConfigStorePostgres(access.url, access.user, access.password, dialect = MonsterDB)
            }
            "MONGODB" -> {
                val mongoConfig = config.getJsonObject("MongoDB")
                if (mongoConfig != null) {
                    val url = mongoConfig.getString("Url")
                    val databaseName = mongoConfig.getString("Database")
                    if (url != null && databaseName != null) {
                        ArchiveConfigStoreMongoDB(url, databaseName)
                    } else {
                        null
                    }
                } else {
                    null
                }
            }
            "CRATEDB" -> {
                val crateConfig = config.getJsonObject("CrateDB")
                if (crateConfig != null) {
                    val url = crateConfig.getString("Url")
                    val user = crateConfig.getString("User")
                    val pass = crateConfig.getString("Pass")
                    if (url != null && user != null && pass != null) {
                        ArchiveConfigStoreCrateDB(url, user, pass)
                    } else {
                        null
                    }
                } else {
                    null
                }
            }
            "SQLITE" -> {
                val dbPath = "${SQLiteDatabasePath.directory(config)}/monstermq.db"
                ArchiveConfigStoreSQLite(dbPath)
            }
            else -> null
        }
    }
}