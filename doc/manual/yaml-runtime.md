# MonsterMQ Core · YAML for listeners, security and storage

[Manual](README.md) · Core 1.8.37

Paths use dots for nesting and `[]` for an item in a YAML sequence. Use nested mappings in the file. An em dash means unset, optional, conditional or no fixed value documented. Defaults are for omitted settings in this snapshot. Treat schema-only entries as compatibility notes. Verify effective behavior on the installed build. Keep credentials and key files private.

Core feature flags default on except VirtualTopicTrees. Some services also require a separate Enabled setting or a saved device. Treat Features.Hmi and HMI.Enabled as alternatives when turning HMI on. To disable HMI or Redfish, set both the feature and the service flag to false. Configure MCP.Enabled explicitly. Omit inherited store overrides. Keep the case of enum values.

The ArchiveGroups and KafkaServer sections document record fields from the configuration schema. In normal database-backed operation use the dashboard, GraphQL or supported import options to manage stored records. A YAML entry alone does not establish a deployed group or device.

## MonsterMQ Core configuration · Top-level settings

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `TCP` | integer 0–65535 | `1883` | Plain MQTT TCP listening port (default: 1883, set to 0 to disable) |
| `WS` | integer 0–65535 | `0` | MQTT over WebSocket listening port (default: 0 disabled, commonly 1884) |
| `TCPS` | integer 0–65535 | `0` | MQTT over TLS/SSL TCP listening port (default: 0 disabled, commonly 8883). Requires SSL KeyStore configuration. |
| `WSS` | integer 0–65535 | `0` | MQTT over Secure WebSocket listening port (default: 0 disabled, commonly 8884). Requires SSL KeyStore configuration. |
| `NATS` | integer 0–65535 | `0` | NATS protocol listener port (0=disabled, default: 0) |
| `NodeName` | string | `hostname` | Custom node name for cluster identification and log prefixing (defaults to hostname if omitted) |
| `MaxPublishRate` | integer ≥ 0 | `0` | Maximum messages per second a single client can publish before being throttled (0 = unlimited) |
| `MaxSubscribeRate` | integer ≥ 0 | `0` | Maximum messages per second delivered to a single client (0 = unlimited) |
| `DefaultStoreType` | `SQLITE`, `POSTGRES`, `MONGODB`, `MONSTERDB` | `SQLITE` | Fallback for persistent stores. Configure each archive group separately. |
| `SessionStoreType` | `MEMORY`, `SQLITE`, `POSTGRES`, `MONGODB`, `MONSTERDB` | `inherit` | Store for sessions and subscriptions. |
| `QueueStoreType` | `MEMORY`, `SQLITE`, `POSTGRES`, `MONGODB`, `MONSTERDB` | [See storage](storage.md) | Store for offline queued messages. |
| `QueueVisibilityTimeoutSeconds` | integer ≥ 1 | `30` | Visibility timeout in seconds for persistent queue stores. Messages delivered to clients but not ACKed within this window become visible again for redelivery. |
| `MaxQueuedMessagesPerClient` | integer ≥ 0 | `10000` | Maximum number of queued offline messages per client in in-memory queues before dropping oldest messages (0 = unlimited). |
| `RetainedStoreType` | `NONE`, `MEMORY`, `HAZELCAST`, `SQLITE`, `POSTGRES`, `CRATEDB`, `MONGODB`, `MONSTERDB` | `inherit` | Store for retained MQTT payloads. Omit to inherit. |
| `QueuedMessagesEnabled` | boolean | `true` | Enable queuing of QoS 1 and QoS 2 messages for offline persistent MQTT sessions. |
| `AllowRootWildcardSubscription` | boolean | `true` | Allow clients to subscribe to '#' (root wildcard). If false, SUBSCRIBE acknowledgements for '#' return failure (0x80) and the client remains connected. |
| `ConfigStoreType` | `SQLITE`, `POSTGRES`, `MONGODB`, `MONSTERDB`, `NONE` | `inherit` | Backend for device and archive definitions. NONE skips normal group loading. |
| `NodeId` | string | `host label` | PeerLink identity. Set explicitly on each peer. NodeName identifies cluster members. |
| `StoreType` | string | `inherit` | General store selector consulted for user and metrics storage. Prefer DefaultStoreType. |

## MonsterMQ Core configuration · Queues

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Queues.SubscriptionQueueSize` | integer | `0` | Queue capacity for subscription add/delete operations (default: 0, unbounded). Set a positive value for a bounded in-memory queue. |
| `Queues.MessageQueueSize` | integer | `0` | Queue capacity for outbound client message queue operations (default: 0, unbounded). Set a positive value for a bounded in-memory queue. |
| `Queues.AcknowledgeAfterWrite` | boolean | `true` | Send the acknowledgement of a QoS 1 or 2 message (PUBACK or PUBREC) after the message is written to the queue store for all persistent sessions that need it. With false, it is sent at once: this is faster, but messages can be lost when the broker fails or its message queue is full. |
| `Queues.DatabaseBatchSize` | integer ≥ 1 | `4000` | Batch/bulk size for database queue write/delete operations (default: 4,000). Larger batches improve write throughput. |
| `Queues.MessageCacheSize` | integer ≥ 1 | `4000` | Number of queued messages fetched and visibility-locked per persistent-session drain batch (default: 4,000). |

## MonsterMQ Core configuration · Metrics

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Metrics.Enabled` | boolean | `true` | Collect broker metrics periodically. |
| `Metrics.StoreType` | `NONE`, `MEMORY`, `SQLITE`, `POSTGRES`, `CRATEDB`, `MONGODB`, `MONSTERDB` | `inherit` | Use the broker backend, MONSTERDB, MEMORY or NONE. |
| `Metrics.CollectionIntervalSeconds` | integer ≥ 1 | `10` | Seconds between samples. Takes precedence over the legacy CollectionInterval. |
| `Metrics.CollectionInterval` | integer ≥ 1 | `10` | Deprecated alias for CollectionIntervalSeconds. |
| `Metrics.RetentionHours` | integer ≥ 1 | `24` | How long metrics history is retained before automatic purging. |
| `Metrics.MaxHistoryRows` | integer ≥ 1 | `3600` | Maximum in-memory metrics rows retained per metric kind when StoreType is MEMORY. |

## MonsterMQ Core configuration · UserManagement

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `UserManagement.Enabled` | boolean | `false` | Enable user authentication and ACL. When false, all clients have unrestricted access. |
| `UserManagement.StoreType` | `SQLITE`, `POSTGRES`, `MONGODB`, `MONSTERDB`, `CRATEDB` | `inherit` | Backend for accounts and ACLs. |
| `UserManagement.PasswordAlgorithm` | string | `bcrypt` | Account password hashing algorithm. Use bcrypt. |
| `UserManagement.CacheRefreshInterval` | integer ≥ 1 | `60` | How often (in seconds) to reload user and ACL data from the database. |
| `UserManagement.DisconnectOnUnauthorized` | boolean | `true` | Control disconnection on unauthorized MQTT operations. |
| `UserManagement.AclCheckOnSubscription` | boolean | `true` | When true (default), ACL is checked at subscribe time against the topic filter. When false (Mosquitto mode), wildcard subscriptions are admitted without an ACL check. In both modes every delivered message is checked against its concrete topic for non-admin users. |

## MonsterMQ Core configuration · SSL

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `SSL.KeyStorePath` | string | `server-keystore.jks` | Path to the keystore file containing the server certificate and private key. When KeyStoreType is PEM, this is the certificate (or fullchain) PEM file path instead. |
| `SSL.KeyStorePassword` | string | `set privately` | Password for accessing the keystore file. Ignored when KeyStoreType is PEM. |
| `SSL.KeyStoreType` | `JKS`, `PKCS12`, `PFX`, `P12`, `PEM` | `JKS` | Keystore format: JKS (Java KeyStore), PKCS12 / PFX / P12 (industry standard), or PEM (separate certificate + private key files, e.g. from Let's Encrypt/certbot). |
| `SSL.KeyPath` | string | — | Path to the private key PEM file. Only used when KeyStoreType is PEM. |
| `SSL.ClientAuth` | `NONE`, `REQUEST`, `REQUIRED` | `NONE` | Enables mutual TLS (mTLS) on the MQTTS (TCPS) listener by requesting/requiring a client certificate, verified against TrustStorePath. NONE is the default and matches prior behavior (no client certificate requested). Not applied to the WSS listener. |
| `SSL.TrustStorePath` | string | — | Path to a truststore (JKS/PKCS12) or a CA certificate PEM file (when TrustStoreType is PEM) used to verify client certificates when ClientAuth is REQUEST or REQUIRED. |
| `SSL.TrustStorePassword` | string | — | Password for accessing the truststore file. Ignored when TrustStoreType is PEM. |
| `SSL.TrustStoreType` | `JKS`, `PKCS12`, `PFX`, `P12`, `PEM` | `JKS` | Truststore format: JKS, PKCS12 / PFX / P12, or PEM (a single CA certificate file). |
| `SSL.UseIdentityAsUsername` | boolean | `false` | When ClientAuth is REQUEST or REQUIRED and the client presents a valid certificate, its Common Name (CN) is used as the authenticated identity and the password check is skipped. The matching user account still governs permissions and ACL rules, and a disabled account is rejected. Only applies to the MQTTS (TCPS) listener. Has no effect if the client presents no certificate or if UserManagement is disabled. |
| `SSL.AutoCreateUser` | boolean | `false` | Only used together with UseIdentityAsUsername. When false (default), a certificate whose Common Name has no user account is rejected, so accounts must be created up front. When true, the account is created automatically on first connect with default, non-admin permissions. |
| `SSL.WSS.KeyStorePath` | string | `inherit` | Path to the keystore file (or certificate/fullchain PEM file when KeyStoreType is PEM) for the WSS listener. |
| `SSL.WSS.KeyStorePassword` | string | `inherit` | Password for accessing the WSS keystore file. Ignored when KeyStoreType is PEM. |
| `SSL.WSS.KeyStoreType` | `JKS`, `PKCS12`, `PFX`, `P12`, `PEM` | `inherit` | Keystore format for the WSS certificate. |
| `SSL.WSS.KeyPath` | string | `inherit` | Path to the WSS private key PEM file. Only used when KeyStoreType is PEM. |

## MonsterMQ Core configuration · MqttTcpServer

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `MqttTcpServer.MaxMessageSizeKb` | integer ≥ 1 | `512` | Maximum MQTT message size in kilobytes. Messages exceeding this limit are rejected. |
| `MqttTcpServer.NoDelay` | boolean | `true` | TCP_NODELAY - disables Nagle's algorithm for instant packet transmission and lowest latency. |
| `MqttTcpServer.ReceiveBufferSizeKb` | integer 8–65536 | `512` | Socket receive buffer size in kilobytes. Recommended: 512KB normal load, 1-2MB high load. |
| `MqttTcpServer.SendBufferSizeKb` | integer 8–65536 | `512` | Socket send buffer size in kilobytes. Should match receive buffer size. |
| `MqttTcpServer.MaxInFlightMessages` | integer ≥ 1 | `10000` | Maximum number of outstanding QoS 1/2 messages in flight per client for MQTT 3.1.1. |
| `MqttTcpServer.ServerReceiveMaximum` | integer ≥ 1 | `100` | Server inbound Receive Maximum advertised in CONNACK for MQTT v5.0 clients. |
| `MqttTcpServer.Instances` | integer | `CPU count` | Listener instances, with a minimum of one. |
| `MqttTcpServer.MaxQueuedMessages` | integer | `100000` | Limit for pending client deliveries. Separate from offline queue storage. |
| `MqttTcpServer.MaxQueuedQoS0Messages` | integer | `10000` | Pending QoS 0 delivery limit per client. |
| `MqttTcpServer.QoS0OverflowPolicy` | string | `DROP_OLDEST` | Choose DROP_OLDEST or DROP_NEWEST for QoS 0 overflow. |

## MonsterMQ Core configuration · Logging

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Logging.Memory.Enabled` | boolean | `true` | Store live system logs in memory for dashboard viewing |
| `Logging.Memory.Entries` | integer 1–1000000 | `1000` | Maximum number of log entries retained in circular buffer |

## MonsterMQ Core configuration · BulkMessaging

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `BulkMessaging.Enabled` | boolean | `true` | Enable batching of outbound messages to connected clients. |
| `BulkMessaging.TimeoutMS` | integer ≥ 1 | `100` | Flush partial delivery batches after this many milliseconds. |
| `BulkMessaging.BulkSize` | integer ≥ 1 | `1000` | Flush delivery batches immediately when this many messages accumulate. |

## MonsterMQ Core configuration · BulkProcessing

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `BulkProcessing.Enabled` | boolean | `false` | Enable worker-thread-based batch processing for inbound publishes. |
| `BulkProcessing.TimeoutMS` | integer ≥ 1 | `50` | Flush partial inbound publish batches after this many milliseconds. |
| `BulkProcessing.BulkSize` | integer ≥ 1 | `1000` | Flush inbound publish batches when this many messages accumulate. |
| `BulkProcessing.WorkerThreads` | integer ≥ 1 | `4` | Number of parallel worker threads used when BulkProcessing is enabled. |

## MonsterMQ Core configuration · Postgres

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Postgres.Url` | string | `jdbc:postgresql://localhost:5432/postgres` | JDBC connection URL (e.g., jdbc:postgresql://localhost:5432/monstermq) |
| `Postgres.User` | string | — | Database user for authentication |
| `Postgres.Pass` | string | — | Database password for authentication |
| `Postgres.Schema` | string | `driver schema` | Optional PostgreSQL schema name. |

## MonsterMQ Core configuration · CrateDB

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `CrateDB.Url` | string | `jdbc:postgresql://localhost:5432/doc` | JDBC connection URL for CrateDB (e.g. jdbc:postgresql://localhost:5432/doc) |
| `CrateDB.User` | string | — | CrateDB username |
| `CrateDB.Pass` | string | — | CrateDB password |

## MonsterMQ Core configuration · MonsterDB

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `MonsterDB.Url` | string | — | JDBC connection URL (e.g. jdbc:postgresql://localhost:8087/monstermq). Needs MonsterDB 0.7.0 or newer. |
| `MonsterDB.User` | string | — | MonsterDB account with permission to write and to create tables |
| `MonsterDB.Pass` | string | — | MonsterDB password |

## MonsterMQ Core configuration · MongoDB

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `MongoDB.Url` | string | `mongodb://localhost:27017` | MongoDB connection string (e.g. mongodb://localhost:27017) |
| `MongoDB.Database` | string | `monstermq` | MongoDB database name for MonsterMQ collections |
| `MongoDB.ReadTimeoutMs` | integer ≥ 1000 | `60000` | Socket read timeout in milliseconds for MongoDB operations (default: 60000) |

## MonsterMQ Core configuration · SQLite

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `SQLite.Path` | string | `sqlite` | Directory for SQLite databases. |
| `SQLite.EnableWAL` | boolean | `true` | Enable WAL (Write-Ahead Logging) mode for superior concurrent read/write throughput. |

## MonsterMQ Core configuration · ArchiveGroups[]

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `ArchiveGroups[].Name` | string | `Default` | Unique identifier for this archive group (e.g. 'Default', 'Sensors', 'Telemetry') |
| `ArchiveGroups[].TopicFilter` | array | `["#"]` | List of MQTT topic patterns matched by this archive group (e.g. ['#', 'sensors/#']) |
| `ArchiveGroups[].RetainedOnly` | boolean | `false` | When true, only messages published with the RETAIN flag set will be archived |
| `ArchiveGroups[].LastValType` | `MEMORY`, `HAZELCAST`, `POSTGRES`, `CRATEDB`, `MONGODB`, `SQLITE`, `MONSTERDB`, `NONE` | `MEMORY` | Backend used to store and quickly read the latest value of each topic |
| `ArchiveGroups[].ArchiveType` | `NONE`, `POSTGRES`, `CRATEDB`, `QUESTDB`, `MONGODB`, `SQLITE`, `MONSTERDB` | `NONE` | Database backend used for long-term historical time-series storage |
| `ArchiveGroups[].DatabaseConnectionName` | string or null | — | Optional name of a saved database connection. Without it, the group uses the section of its database type. |
| `ArchiveGroups[].RedisDbNumber` | integer or null ≥ 0 | — | Optional Redis database index (0-15) exposing this group's last-value cache via RedisServer |
| `ArchiveGroups[].LastValRetention` | string or null | — | Persistent store retention duration or a memory value count such as 50k. |
| `ArchiveGroups[].ArchiveRetention` | string or null | — | History retention duration such as 7d. Check backend support. |
| `ArchiveGroups[].PurgeInterval` | string or null | — | Duration interval between automatic database purge cycles (e.g. '1h', '24h') |
| `ArchiveGroups[].PayloadFormat` | `DEFAULT`, `JSON` | `DEFAULT` | Format for storing payloads. 'JSON' enables nested column indexing where supported. |
| `ArchiveGroups[].QueueType` | `NONE`, `MEMORY`, `DISK` | `NONE` | Store-and-forward buffer type: NONE (unbuffered direct write), MEMORY (RAM buffer), or DISK (persistent buffer) |
| `ArchiveGroups[].QueueSize` | integer ≥ 1 | `100000` | Buffer queue capacity in number of messages before applying backpressure |
| `ArchiveGroups[].BulkSize` | integer ≥ 1 | `4000` | Number of archived messages accumulated before executing a bulk database insert |
| `ArchiveGroups[].BulkTimeoutMs` | integer ≥ 1 | `250` | Maximum time to wait before flushing partial database write batches |
| `ArchiveGroups[].QueueDiskPath` | string | `data/queue` | Filesystem path for persistent disk buffer files when QueueType is DISK |
| `ArchiveGroups[].LastValReadOnly` | boolean | `false` | When true, live topic value caching is disabled while keeping last values readable and queryable |
| `ArchiveGroups[].ArchiveReadOnly` | boolean | `false` | When true, historical message recording is disabled while keeping history queries and analytics active |

## MonsterMQ Core configuration · Backpressure

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Backpressure.Enabled` | boolean | `true` | Pause reads when the broker is overloaded. |
| `Backpressure.MaxEventLoopLagMs` | integer | `500` | Lag threshold in milliseconds for overload detection. |
| `Backpressure.MaxPauseMs` | integer | `1000` | Bound the duration of a read pause in milliseconds. |

## Related guides

- [YAML for services and feature flags](yaml-services.md)
- [PeerLink YAML settings](yaml-peerlink.md)
