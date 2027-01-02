# Database Configuration

MonsterMQ supports several backends for sessions, retained messages, archive groups, metrics, and user data. The broker reads a small set of connection properties from `config.yaml` and builds the schema it needs at runtime. This page documents the options that are actually consumed by the code base.

## Choosing Store Types

At start-up MonsterMQ determines which implementation to use for each logical store (`broker/src/main/kotlin/Monster.kt`). You can either set individual store types or rely on `DefaultStoreType` as a fallback.

```yaml
# Optional global default (used whenever a specific type is not supplied)
DefaultStoreType: POSTGRES

# Explicit overrides
SessionStoreType: POSTGRES
RetainedStoreType: SQLITE
ConfigStoreType: POSTGRES
```

Valid values are `POSTGRES`, `MONSTERDB`, `CRATEDB`, `MONGODB`, `SQLITE`, `MEMORY`, `HAZELCAST`, and `NONE` depending on the store. Pick only the types supported by the component you are configuring (e.g. `SessionStoreType` accepts `POSTGRES`, `MONSTERDB`, `MONGODB`, `SQLITE`, and `MEMORY`; it does not accept `CRATEDB`).

## Backend Sections

For each backend provide the minimal set of properties below. Connection properties are backend-specific. JDBC URL options can also affect client connection behavior; do not assume arbitrary YAML pool or SSL keys are parsed.

### PostgreSQL

```yaml
Postgres:
  Url: jdbc:postgresql://db-host:5432/monstermq
  User: system
  Pass: manager
  Schema: mqtt_broker    # Optional: defaults to 'public' if not specified
```

#### PostgreSQL Schema Support (Optional)

By default, all PostgreSQL objects are created in the `public` schema. You can optionally specify a custom schema using the `Schema` parameter to:

- **Multi-tenant deployments** - Use different schemas for different tenants in the same database
- **Organization standards** - Follow your organization's database naming and schema conventions
- **Environment isolation** - Separate dev/staging/prod data within the same database instance

**Features:**
- The specified schema is **automatically created** if it doesn't exist
- Schema is applied to all PostgreSQL stores (sessions, messages, archives, metrics, users)
- Uses `SET search_path` on connections managed by these stores
- Omit `Schema` to retain the default schema behavior

**Example - Multi-environment setup:**

```yaml
# Production environment
Postgres:
  Url: jdbc:postgresql://db.example.com:5432/monstermq
  User: system
  Pass: manager
  Schema: prod_mqtt_broker

```

Use a separate configuration for staging:

```yaml
Postgres:
  Url: jdbc:postgresql://db.example.com:5432/monstermq
  User: system
  Pass: manager
  Schema: staging_mqtt_broker
```

PostgreSQL stores manage JDBC connections internally. Message, metrics, and user stores create their tables automatically (`broker/src/main/kotlin/stores/dbs/postgres/MessageStorePostgres.kt`).

### CrateDB

```yaml
CrateDB:
  Url: jdbc:postgresql://crate-host:5432/monstermq
  User: crate
  Pass: ""
```

CrateDB uses the PostgreSQL protocol; the URL format matches the standard JDBC connection string. Table creation is handled by the corresponding store class (`broker/src/main/kotlin/stores/dbs/cratedb/MessageStoreCrateDB.kt`).

### MongoDB

```yaml
MongoDB:
  Url: mongodb://system:manager@mongo-host:27017
  Database: monstermq
  ReadTimeoutMs: 60000  # Cursor read timeout
```

The connection string, database name, and optional read timeout are consumed (`broker/src/main/kotlin/stores/dbs/mongodb/MessageStoreMongoDB.kt`, `UserFactory` for user storage).

### SQLite

```yaml
SQLite:
  Path: "./data"
  EnableWAL: true
```

The section is optional. Without `Path` the broker uses the directory `sqlite` below its working directory.

`Path` names a writable directory, which the broker creates if missing. The broker creates `monstermq.db` (and per-archive files) inside that directory and validates the path on start (`broker/src/main/kotlin/Monster.kt`).

### QuestDB (historical archives)

```yaml
QuestDB:
  Url: "ws::addr=questdb:9000;"
  User: admin
  Pass: replace-with-your-password
```

Select `ArchiveType: QUESTDB` in an archive group. Ingestion uses the QuestDB client
connection string; reads use PGWire on port 8812 for that host. A JDBC URL can be
supplied instead; the broker then derives ingestion on port 9000. The URL parser
is in `MessageArchiveQuestDB.parseQuestDbUrls()`. Credentials for an authenticated
ingestion endpoint must also be included in its connection string as required by
the QuestDB client; the separate `User`/`Pass` fields feed the JDBC connection.
QuestDB is not a session, queue, or last-value store.

QuestDB limits the size of a row, by default to about 2 MB. Payloads are stored as
base64, so a payload above about 1.5 MB is not archived, and the log contains a
warning. The other messages are not affected.

### MonsterDB

```yaml
DefaultStoreType: MONSTERDB     # Or only single stores, see below

MonsterDB:
  Url: jdbc:postgresql://monsterdb-host:8087/monstermq
  User: monstermq
  Pass: replace-with-your-password
```

[MonsterDB](https://github.com/vogler75/monster-db) uses the PostgreSQL protocol.
The broker needs version 0.7.0 or newer. `MONSTERDB` is available for every store:

| Setting | What is stored |
|---|---|
| `SessionStoreType`, `QueueStoreType`, `RetainedStoreType` | Sessions, queued messages, retained messages |
| `ConfigStoreType` | Archive groups, devices and the data catalog |
| `UserManagement.StoreType` | Users and ACL rules |
| `Metrics.StoreType` | Metrics as a time series. This setting also works if the other stores use another database. |
| `ArchiveType` and `LastValType` of an archive group | History as a time series, and last values |
| `storeType` of a [Kafka server](kafka.md) | Its streams and consumer positions |

AI agents with `persistMemory` use it if it is the `DefaultStoreType`. Only histories
and metrics are time series. All other stores are ordinary tables.

- Create the database first, for example with `CREATE DATABASE monstermq`. The
  broker creates the tables.
- MonsterDB has no schemas, so the broker rejects the setting `Schema`. Give each
  broker a database of its own instead. Only the brokers of a cluster share one.
- If a store uses `MONSTERDB` and the section is missing or has a `Schema`, the
  broker does not start. The log names the settings. If only an archive group or a
  Kafka server uses it, the broker starts, but the group does not archive and the
  Kafka server stores nothing. The log says why.
- The type `POSTGRES` also works with a MonsterDB server for some stores, but not for
  the device configuration, and its history is an ordinary table that keeps every key
  in memory. The broker does not detect MonsterDB behind `Postgres.Url`.
- There is no migration between the types. Metrics need a new table: if a table
  `metrics` of the type `POSTGRES` exists, the log contains an error and no metrics
  are stored until you drop it.

**Limits of MonsterDB**

- Sessions, queues, retained messages and last values keep their keys in memory. Plan
  for the number of queued messages, not only for their size.
- A message above about 16 MiB cannot be stored. It is not queued for persistent
  sessions, and the log contains an error. In the history and the last values it is
  missing with a warning. Smaller messages are not affected.
- One commit holds 16 MiB and 100,000 rows. The broker writes more queued messages in
  several parts and [acknowledges](clustering.md#acknowledged-messages) them when all
  parts are stored. If the connection ends between two parts, the broker writes all of
  them again, and subscribers can get messages twice.
- MonsterDB runs at most 16 statements at the same time, for all brokers and other
  clients of the server together, and refuses any other one. The broker repeats a
  refused read or write of messages, sessions and last values for about five seconds.
  After that it is an error, as if the database was not available. An archive group
  uses one connection for the history and one for last values, so many groups under
  load become slower.
- One large retained message or last value makes every query with a wildcard on the
  same table slow, also for other topics. With 200,000 small values and one of 500 KB,
  a query took about 14 seconds. MonsterDB stops a query after 30 seconds
  (`QUERY_TIMEOUT_MS`), and then a new subscriber gets no retained messages. Do not
  use retained messages or last values for large payloads if there are many topics.
- Times must be between the years 1678 and 2261. The history and the last values do
  not store a message with another time, and the log contains a warning. Queries can
  use any start and end time.
- Use a single node, an active/passive pair or a majority cluster. Active/active is
  not suitable, because it has no increasing numbers and no foreign keys.
- See [Archiving](archiving.md#monsterdb) for the differences of the history.

**Active/passive pair**

Enter both nodes, and the broker connects to the one that accepts writes:

```yaml
MonsterDB:
  Url: jdbc:postgresql://node1:8087,node2:8087/monstermq
```

After a planned switch the broker finds the new active node within about five
seconds. Queued messages wait in the broker and are written then. Other changes of
this time are lost: metrics, last values, retained messages and their deletion, and
subscriptions of persistent sessions. History is missing too, unless the group has the
`queueType` `MEMORY` or `DISK`. With only one node in the URL, the broker waits until
this node is active again. If you set `targetServerType` in the URL yourself, the
broker does not check for a switch.

With `require_two_copies`, MonsterDB pauses writes while a node is missing. The broker
repeats them for about five seconds. If the pause is longer, the same changes are lost
as in a planned switch: after the pause, old retained messages are back, and after the
next start of the broker a persistent session lacks its new subscriptions. Only queued
messages, and history with the `queueType` `MEMORY` or `DISK`, wait until the end of
the pause. If a write is stored on one node and the other one does not confirm it,
the log contains a warning. Publishers then get the
[acknowledgement](clustering.md#acknowledged-messages) of their queued messages when
both nodes have them, and the messages are not stored twice.

Without `require_two_copies`, MonsterDB also confirms writes while only one node is
running. Messages that are acknowledged in this time are lost if this node then fails
and you promote the other one.

**Updates, and brokers that do not know this type**

- Update every broker of a cluster before you use `MONSTERDB`.
- Before you go back to an older broker, delete all archive groups and connections of
  this type. Otherwise an older broker with its configuration in PostgreSQL starts
  without any archive group. Also change the `storeType` of Kafka servers. An older
  broker starts them with another, empty store: clients do not see the old messages,
  offsets start again at 1, and new messages are missing in MonsterDB after the update.
  The log contains only a warning.
- MonsterMQ Edge does not support this type. If Edge shares a SQLite configuration
  database, it does not start these groups, and the log says why. Do not save these
  groups or connections in Edge or in a dashboard that is connected to Edge. This can
  replace their type or remove the selected connection of a group, and then Core does
  not start the groups or writes them to another database.
- Independent of this type, Edge cannot use all archive groups of a configuration
  database that Core has created. With PostgreSQL it loads none, with SQLite it does
  not start groups with a saved connection. Core does not start with a PostgreSQL
  database that Edge has created.

### Saved database connections

Archive groups can select a saved database connection through
`databaseConnectionName` instead of the global backend section. Manage these
through the dashboard or the `archiveGroup` GraphQL mutation group (`createDatabaseConnection`,
`updateDatabaseConnection`, `deleteDatabaseConnection`); consult
[`schema-mutations.graphqls`](../broker/src/main/resources/schema-mutations.graphqls)
for supported connection fields. See [Archiving](archiving.md) for group selection.
A connection of the type `MONSTERDB` must not have a schema. Otherwise the groups
that use it do not start, and the log says why.

Kafka integration is a message bus/bridge/server feature, not a current historical
archive backend; see [Kafka](kafka.md).

## Metrics Store

The running broker defaults to `StoreType`, then `DefaultStoreType`, then
`SQLITE`. An explicit persistent metrics store must match this broker store type;
`MEMORY`, `NONE` and `MONSTERDB` can be selected independently.

```yaml
Metrics:
  Enabled: true
  CollectionIntervalSeconds: 10
  RetentionHours: 24
  MaxHistoryRows: 3600
  StoreType: MEMORY
```

`MetricsStore.Type` is a legacy alias for `Metrics.StoreType`;
`CollectionInterval` is a legacy alias for `CollectionIntervalSeconds`.

## Recap

- Arbitrary connection-pool or replication keys are not generic broker settings. Configure database-server behavior in the database, and archive retention on the archive group.
- Schema creation, indices, and connection management are handled internally by each store implementation. Adjust database-level performance settings directly on your database server.
- When using SQLite, ensure the broker can create and write its target directory.

## Queue Storage

`QueueStoreType` accepts `POSTGRES`, `MONSTERDB`, `MONGODB`, or `SQLITE`. If omitted, it
follows `DefaultStoreType`, then a non-memory `SessionStoreType`, then `SQLITE`.
Set it explicitly when a global default is unsuitable for queues. Current queue
stores use the V2 single-table implementation. A `MEMORY` session store uses an
in-memory SQLite database; it does not make the separate queue store volatile.
