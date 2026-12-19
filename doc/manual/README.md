# MonsterMQ Core operator and API manual

**Core 1.8.37** · [Source snapshot dbdc0d41](https://github.com/vogler75/monster-mq/tree/dbdc0d41b44049418efa2d65d2b1f3a0e279c214) · Kotlin and Vert.x on Java 21

Choose Core when clients must resume on another cluster member, or when the broker needs to interact with PLCs, run visual workflows or enforce schemas. A single JVM and SQLite are sufficient to try a standalone node. Decide separately where to persist MQTT state, which telemetry to archive and which connectors may write to equipment.

[Documentation home](../README.md)

## Operating the broker

- [Core and Edge compared](comparison.md)
- [Installation and first connection](getting-started.md)
- [MQTT delivery and sessions](mqtt.md)
- [Users, ACLs and TLS](security.md)
- [Persistence and history](storage.md)
- [Integrations and protocol bridges](integrations.md)
- [Federation and recovery](federation.md)
- [Applications and automation](applications.md)
- [Monitoring and troubleshooting](operations.md)

## Installation and operation

- [Installation & Setup](../installation.md)
- [Running MonsterMQ as a Windows service](../windows-service.md)
- [Configuration Reference](../configuration.md)
- [Database Configuration](../databases.md)
- [Message Archiving](../archiving.md)
- [Clustering](../clustering.md)
- [Monitoring and Metrics](../monitoring.md)
- [Grafana Integration](../grafana.md)

## MQTT and access control

- [MQTT 5](../mqtt5.md)
- [Security](../security.md)
- [User Management](../users.md)
- [Access Control Lists](../acl.md)
- [System Logging: Migration from MQTT](../mqtt-logging.md)

## Protocol servers and bridges

- [Redis protocol server](../redis-server.md)
- [MQTT Client Bridge](../mqtt-client.md)
- [NATS Integration](../nats.md)
- [Kafka Integration](../kafka.md)
- [Zenoh federation](../zenoh.md)
- [PeerLink](../peerlink.md)

## Industrial devices and data sinks

- [OPC UA Integration](../opcua.md)
- [OPC UA Client](../opcua-client.md)
- [OPC UA Server](../opcua-server.md)
- [WinCC OA Integration](../winccoa.md)
- [WinCC Unified Integration](../winccua.md)
- [Neo4j Graph Database Integration](../neo4j.md)
- [Snowflake JDBC Logger Configuration](../snowflake.md)
- [Redfish Gateway](../redfish-gateway.md)

## Web APIs and automation

- [GraphQL API](../graphql.md)
- [GraphQL System Logs Subscription](../graphql-system-logs.md)
- [REST API](../rest-api.md)
- [MCP server](../mcp.md)
- [Workflows (Flow Engine)](../workflows.md)
- [Flow Engine Runtime](../flow-engine.md)
- [AI Agents](../ai-agents.md)
- [AI Topic Analysis](../ai-topic-analysis.md)

## YAML configuration

- [YAML for listeners, security and storage](yaml-runtime.md)
- [YAML for services and feature flags](yaml-services.md)
- [PeerLink YAML settings](yaml-peerlink.md)

## API reference

- [REST operation reference](rest.md)
- [GraphQL operations and custom scalars](graphql.md)
- [GraphQL input objects](graphql-inputs.md)
- [GraphQL enumerations](graphql-enums.md)
- [GraphQL result types and nested operations](graphql-results.md)

## Version and sources

This manual covers MonsterMQ Core 1.8.37 at revision `dbdc0d41`. For a different version, compare the installed schema and effective configuration with the matching release sources. See the [configuration schema](https://github.com/vogler75/monster-mq/blob/dbdc0d41b44049418efa2d65d2b1f3a0e279c214/broker/yaml-json-schema.json), [startup defaults](https://github.com/vogler75/monster-mq/blob/dbdc0d41b44049418efa2d65d2b1f3a0e279c214/broker/src/main/kotlin/Monster.kt), [HTTP API](https://github.com/vogler75/monster-mq/blob/dbdc0d41b44049418efa2d65d2b1f3a0e279c214/broker/src/main/resources/openapi.yaml), [GraphQL schema](https://github.com/vogler75/monster-mq/tree/dbdc0d41b44049418efa2d65d2b1f3a0e279c214/broker/src/main/resources) and [operator guides](https://github.com/vogler75/monster-mq/tree/dbdc0d41b44049418efa2d65d2b1f3a0e279c214/doc).
