# Store type MONSTERDB

**Status:** implemented in Core (steps 1 and 2). MonsterMQ Edge (step 3) and the additions in MonsterDB (step 4) are open. The GraphQL change was approved on 2027-01-02 for Core. Tracked in [#255](https://github.com/vogler75/monster-mq/issues/255).

**Goal:** MonsterMQ gets a store type `MONSTERDB` that writes archives and metrics to [MonsterDB](https://github.com/vogler75/monster-db) as time series. All other stores reuse the PostgreSQL classes.

## Today

MonsterDB speaks the PostgreSQL protocol, so the store type `POSTGRES` already works for part of the stores. The [MonsterDB guide](https://github.com/vogler75/monster-db/blob/main/docs/monstermq.md) describes the setup.

| Store | With `POSTGRES` on MonsterDB |
|---|---|
| Sessions, queues, retained messages, users, archive configuration | Work, also in a broker cluster |
| Archives and metrics | Ordinary tables that keep every key in memory. Only for small amounts of data. |
| Device configuration | Does not start, because MonsterDB rejects its `DO` block |

## Why a store type of its own

200,000 messages on 1,000 topics, single run with a MonsterDB debug build. Only the ratios count.

| | Ordinary table | Time series |
|---|---:|---:|
| Last 100 messages for `plant/line3/#` | 1,499 ms | 52 ms |
| Hourly average of all topics | 816 ms | 329 ms with a typed value column |
| Purge of half the data | 2,931 ms | 644 ms |
| Added memory | 129 MB, grows with every message | 77 MB, can be limited |

`POSTGRES` should not detect MonsterDB and switch silently. The table layout would then depend on the server behind the URL. There is no warning in the log either.

## Design

### Archive

```sql
CREATE TIMESERIES TABLE IF NOT EXISTS archive (
    time TIMESTAMPTZ NOT NULL,
    topic TEXT NOT NULL,
    value DOUBLE PRECISION,
    payload_blob BYTEA,
    payload_json JSONB,
    qos INT,
    retained BOOLEAN,
    client_id TEXT,
    message_uuid TEXT
) TIME time TAGS (topic);
```

- **`value`** holds the payload when it is a plain number. Aggregations then need no cast, and Grafana can query the table with InfluxQL or PromQL.
- **JSON payloads:** selected fields can become generated columns.
- **Writes** are plain inserts in autocommit. MonsterDB rejects `ON CONFLICT` and transactions for time series. Repeating a write is safe, because the same point replaces itself.
- **Purge** is `DELETE ... WHERE time < ?` in autocommit.
- **No** index on the time column and no TimescaleDB check. Aggregation always uses `time_bucket`.
- **Limits:** a commit holds up to 100,000 rows and 16 MiB, so split batches by size as `QueueStorePostgres` does.
- **Changed behavior:** if two messages have the same topic and microsecond, the last one wins. PostgreSQL keeps the first one.

### Metrics

A time series with the tags `metric_type` and `identifier`, and the same rules for writes and purge.

### Other stores

- Share the SQL of the PostgreSQL classes through a small dialect object. Do not copy the classes.
- **Device configuration:** plain `ALTER TABLE` statements instead of the `DO` block.
- **Conflicts:** retry on `40001`. Never retry automatically when the outcome of a commit is unknown, except for time series. If MonsterDB says that the changes are stored on one node, the queue does not write them again, but acknowledges them only after a later commit that both nodes have.
- **Queue writes:** MonsterDB has no savepoints. A batch that is too large for one commit is halved, each part is a transaction of its own, and a repetition leaves out the parts that are stored. Only data errors (class 22) and `54000` for a single message above 8 MiB are final. All other errors are repeated.
- **Row counts:** set `monsterdb.conflict_counts` to `lower`, because the broker ignores the counts of its deletes.
- **Schema:** reject the setting `Schema`, because MonsterDB has no `CREATE SCHEMA`.

### Configuration

- A section `MonsterDB` with `Url`, `User` and `Pass`. An archive in MonsterDB can then run next to sessions in PostgreSQL or SQLite.
- `MONSTERDB` in every place that offers a store type: default, session, queue, retained, configuration, archive, last value, metrics and user stores, Kafka queue, agent chat memory and saved database connections. This also includes `yaml-json-schema.json`, the GraphQL enums and the dashboard.
- The GraphQL change was approved on 2027-01-02, for Core only.

The QuestDB archive is the closest example in the code: an archive destination that uses the PostgreSQL protocol and has a section of its own.

## Steps

### 1. Archive and metrics

- [x] `MessageArchiveType.MONSTERDB` and `MetricsStoreType.MONSTERDB` with the time series above
- [x] Section `MonsterDB`, saved database connections, YAML schema and GraphQL
- [ ] Dashboard, in its own repository
- [x] Create the archive table before `MessageHandler` gets the archive group. Otherwise a group that is enabled at runtime can archive nothing until the next start. This also affects `POSTGRES`.
- [x] Deploy `SQLiteVerticle` for `ConfigStoreType: SQLITE`. Startup fails today unless the session, queue or retained store also uses SQLite, which affects exactly this mixed setup.

This step has the largest benefit and the lowest risk, because sessions and queues stay where they are.

### 2. Remaining stores

- [x] Dialect object for the PostgreSQL classes
- [x] Device configuration, data catalog, sessions, queue, retained messages, users, archive configuration, Kafka queue and agent chat memory
- [x] Reconnect when the connected node has become read-only. After a planned switch of an active/passive pair, the broker stayed on the old node and delivery stopped until the connection was closed.

### 3. MonsterMQ Edge

- [ ] The same archive layout in the Go broker, tracked in an issue of its own there

### 4. Useful additions in MonsterDB

- [ ] `mqtt_match(topic, filter)` for correct `+` and `#` matching. `getHistory` replaces only `#` today and ignores `+`.
- [ ] The newest value per topic from an index. The last value store could then read from the archive instead of writing everything twice.

## Verification

1. The store tests give the same results on PostgreSQL and MonsterDB, except for the documented difference with equal timestamps.
2. An archive larger than memory can be written, queried, aggregated and purged.
3. A broker with `MONSTERDB` for all stores and an empty database starts twice without errors, once to create the tables and once with existing ones.
4. The cluster tests for session moves, broker failure and database restart lose no message.
5. Speed and memory are measured with release builds, against PostgreSQL on the same machine.

State: 1, 3 and 4 are done, 4 with one MonsterDB node and two brokers. 2 and 5 are open. A planned switch of an active/passive pair, and a pair with `require_two_copies` whose passive node stops answering, were also tested with a running broker. No queued message was lost or stored twice.

## Not part of this plan: Kafka-like queue

A shared log would store each QoS 1 or 2 message once, with a position per session, instead of one copy per offline client. The following measurements are for a later decision. They cover 2,000 messages for 50 offline clients with a debug build.

| | Today, one copy per client | Shared log |
|---|---:|---:|
| Messages stored per second | 174 | 8,382 |
| Messages delivered per second | 2,675 | 13,601 |
| Added memory | 118 MB | 10 MB |
| Added disk space | 69 MB | 2 MB |

- With one receiver per message, both are about equally fast.
- MonsterDB would first need offsets that are assigned at commit. With identity numbers and two writers, a reader can skip a message for good.
- Old messages would be deleted by time, so sessions that stay away longer lose them.
- The Kafka server could then read archive tables without a second copy.
