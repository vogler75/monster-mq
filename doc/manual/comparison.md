# MonsterMQ Core · Core and Edge compared

[Manual](README.md) · Core 1.8.37

| Requirement | MonsterMQ Core | MonsterMQ Edge |
|---|---|---|
| Run on an industrial PC or ARM gateway | JVM with Java 21 | Standalone Go executable, including Linux ARM builds |
| MQTT clients | 3.1.1 and 5, TCP, TLS, WS and WSS | 3.1, 3.1.1 and 5, TCP, TLS, WS and WSS |
| Subscription distribution | Use ordinary subscriptions. Core rejects shared subscriptions in this snapshot | Shared subscriptions available, including `$share/group/filter` |
| Keep client state across node failover | Hazelcast cluster with shared persistent stores | Independent sessions per broker |
| Forward accepted messages between sites | PeerLink with Core or Edge, or MQTT bridges | PeerLink with Core or Edge, or MQTT bridges |
| Local persistence | SQLite directory, PostgreSQL, MonsterDB, MongoDB | SQLite file, PostgreSQL, MongoDB, special embedded WinCC OA mode |
| Protocol access | Native NATS, Kafka and Redis servers, client bridges including NATS and Redis | Native NATS, Kafka and Redis servers, MQTT and Kafka client bridges |
| Integrate plant equipment | OPC UA client and server, PLC4X, Sparkplug B decoder, WinCC OA and Unified | WinCC OA and Unified, native OA embedding, video snapshots |
| Process data | Flows, scripts, AI agents, schema policies, database loggers | Scripts, native WinCC OA UNS modeler, camera and host telemetry |
| Application access | Dashboard, GraphQL, REST, SSE, MCP, Prometheus, I3X | Dashboard, GraphQL, REST, SSE, MCP and Prometheus |

Use the manual for the running broker. Configuration keys, feature defaults, API fields and authentication tokens differ. The tables describe this source snapshot. Packages, container examples and saved device records can override defaults. Check the running version and enabled features after upgrades.

## Related guides

- [Installation and first connection](getting-started.md)
