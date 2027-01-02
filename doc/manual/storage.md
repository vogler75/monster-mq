# MonsterMQ Core · Persistence and history

[Manual](README.md) · Core 1.8.37

## Which store answers which question?

| Question | Data source | How to check |
|---|---|---|
| What will a new MQTT subscriber receive? | Retained store, plus matching live traffic | `retainedMessage` or REST `?retained` |
| What arrived most recently, even without retain? | Archive group's last-value store | `currentValue` or REST `?group=Default` |
| Which samples arrived yesterday? | Group's history archive | `archivedMessages` with UTC bounds |
| Which clients can resume? | Session and subscription store | `sessions`, client ID and Session Present |
| What waits for disconnected clients? | Offline queue store | Broker queue metrics and a reconnect test |
| Which devices start automatically? | Configuration store and node assignments | Saved records, enabled state and connector metrics |
| How did the broker perform? | Metrics store and log buffer | `brokers.metricsHistory` and `systemLogs` |

On a fresh database-backed configuration, the broker provisions `Default` with `#`, in-memory last values and history type `NONE`. Existing groups retain their settings. A current value can therefore disappear after restart even if MQTT retained messages survive. Changing a group's filters affects future ingestion. It does not backfill old samples.

## Core persistence choices

Set `DefaultStoreType` to `SQLITE`, `POSTGRES`, `MONSTERDB` or `MONGODB`. Omit a store override to inherit. The runtime treats explicit enum strings literally, so avoid the schema placeholder `DEFAULT`. With no override or default, sessions, retained and configuration use SQLite. The queue also considers an explicitly configured persistent session backend before falling back to SQLite.

| Store | Core choices and operational consequences |
|---|---|
| Sessions | SQLite, PostgreSQL, MonsterDB, MongoDB or `MEMORY`. Memory uses volatile SQLite. |
| Queue | SQLite, PostgreSQL, MonsterDB, MongoDB or `MEMORY`. Set `QueueVisibilityTimeoutSeconds` and `MaxQueuedMessagesPerClient` separately from per-socket queues. |
| Retained and last values | Common persistent stores, `MEMORY`, distributed `HAZELCAST` or CrateDB where supported. `NONE` disables a group's last values. |
| Configuration | SQLite, PostgreSQL, MonsterDB or MongoDB. `NONE` skips normal archive group initialization. |
| History | `SQLITE`, `POSTGRES`, `MONGODB`, `CRATEDB`, `QUESTDB` or `MONSTERDB` with a suitable connection. `NONE` omits historical writes. |
| Metrics | Persistent selection must match the broker store. `MONSTERDB`, `MEMORY` and `NONE` are alternatives. |

`SQLite.Path` is a directory containing `monstermq.db` and potentially additional database files. Preserve the whole directory and use a consistent backup procedure when WAL is active. PostgreSQL uses a JDBC URL. For a database called `plant` the URL is `jdbc:postgresql://db.example.org:5432/plant`. Supply `Postgres.User` and `Postgres.Pass` privately. `Postgres.Schema` selects the schema. MonsterDB has the same settings in the section `MonsterDB`, but no schemas. Read [MonsterDB](../databases.md#monsterdb) before you select it, above all if MonsterMQ Edge uses the same configuration database. MongoDB uses `MongoDB.Url` and `MongoDB.Database`. For a memory last-value store specify a record count such as `50k` for last-value retention. Time-based retention on persistent stores supports units such as `s`, `m`, `h`, `d` and `w`. Use a named database connection for archive backends with separate credentials or lifecycles.

## Create and query a historical archive

This example assumes the [SQLite starter configuration](getting-started.md). Use an administrator account. Check for an existing group before creating `LabHistory`. For a different database select an available backend and connection. Validate retention and free space before enabling a busy filter.

```graphql
mutation CreateLabHistory {
  archiveGroup {
    create(input: {
      name: "LabHistory", topicFilter: ["lab/+/temperature"],
      retainedOnly: false, lastValType: MEMORY, archiveType: SQLITE,
      archiveRetention: "7d", purgeInterval: "1h"
    }) { success message archiveGroup { name enabled } }
  }
}
```

```graphql
query CheckHistory {
  archiveGroup(name: "LabHistory") {
    name enabled deployed topicFilter retainedOnly lastValType archiveType
    databaseConnectionName archiveRetention purgeInterval archiveReadOnly
  }
}
```

If the group is disabled, enable it in the dashboard or use `archiveGroup.enable(name: "LabHistory")`. Wait until it is deployed. Publish two new samples on `lab/oven1/temperature` and wait for the batch to flush. Query the same group explicitly.

```graphql
query ReadLabHistory {
  currentValue(topic: "lab/oven1/temperature", archiveGroup: "LabHistory", format: TEXT) {
    topic payload timestamp
  }
  archivedMessages(topicFilter: "lab/+/temperature", archiveGroup: "LabHistory",
                   format: TEXT, limit: 20) {
    topic payload timestamp qos clientId
  }
}
```

Use `startTime` and `endTime` as ISO 8601 strings for reproducible windows. `aggregatedMessages` takes exact topics, interval, functions and optional JSON field paths. Availability depends on the archive implementation. Inspect a raw sample before selecting numeric fields. A wildcard read over a large subtree can be expensive even with an output limit.

## Archive design and retention

Give short-lived telemetry and long-term audit events separate groups. A message can match several groups and multiply writes. `retainedOnly` filters ingestion. `lastValReadOnly` and `archiveReadOnly` stop corresponding writes while preserving reads. Set last-value and historical retention independently. A purge interval schedules cleanup, so expiry does not guarantee immediate disk reclamation. Check oldest and newest timestamps through at least one purge cycle.

Track ingestion rate, database write time, buffer occupancy and failures. Batch size controls how many entries can accumulate before writing. Timeout controls the wait for partial batches. An in-memory buffer can lose pending writes during a crash. Where supported, a disk buffer needs a durable writable directory and an explicit disk budget. An archive buffer is separate from the MQTT offline queue. For 10 samples/s over seven days expect 6,048,000 history rows per matching group before purging.

Before switching databases, stop writers, take a consistent backup and restore it into an isolated environment. Verify groups, device ownership, permissions, retained values, sessions, queued messages and history. Preserve keys and external files separately. The brokers share layouts for common stores, but runtime options and supported connectors differ. Avoid running two independent brokers against the same live session database as a migration strategy.

## Related guides

- [YAML for listeners, security and storage](yaml-runtime.md)
- [GraphQL input objects](graphql-inputs.md)
- [Database Configuration](../databases.md)
- [Message Archiving](../archiving.md)
