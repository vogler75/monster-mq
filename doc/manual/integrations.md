# MonsterMQ Core · Integrations and protocol bridges

[Manual](README.md) · Core 1.8.37

## MQTT client bridges

Enable `Features.MqttClient`. Create one bridge per broker pair on one side only. Prefer a single outbound mapping for the first test. Give each bridge a unique remote client ID. The following operations create a disabled bridge, then add a mapping. Supply the actual owning node and a TLS URL such as `ssl://upstream.example.org:8883`. Configure any credentials privately before enabling the bridge.

```graphql
mutation StageBridge($node: String!, $url: String!) {
  mqttClient {
    create(input: {
      name: "lab_upstream", namespace: "lab", nodeId: $node, enabled: false,
      config: {
        brokerUrl: $url, clientId: "lab-upstream-01",
        protocolVersion: 5, sslVerifyCertificate: true,
        cleanSession: true, keepAlive: 60
      }
    }) { success errors }
  }
}
```

```graphql
mutation AddRoute {
  mqttClient {
    addAddress(deviceName: "lab_upstream", input: {
      mode: "PUBLISH", localTopic: "lab/oven1/temperature",
      remoteTopic: "site1/oven1/temperature", qos: 1
    }) { success errors }
  }
}
```

Inspect `mqttClients(name: "lab_upstream")` and the effective topic mapping. Enable the bridge with `mqttClient.toggle`. Watch the remote topic while publishing locally. `PUBLISH` sends local messages upstream. `SUBSCRIBE` receives from a remote topic or filter. Verify path removal and namespace handling with two different leaves before mapping an entire subtree.

Set `protocolVersion` explicitly to 4 for MQTT 3.1.1 or 5 for MQTT 5. For a private CA use `tlsCaCertPath`. For client authentication, set `tlsClientCertPath`, `tlsClientKeyPath` and `tlsClientKeyFormat` as appropriate. For a PKCS12 client bundle use the certificate path and bundle password. `tlsServerName` controls the server identity. Keep certificate verification enabled and verify the service user can read the files.

Decide what should happen during an upstream outage. Review `bufferEnabled`, `bufferImplementation`, `bufferSize`, `persistBuffer` and `deleteOldestMessages`. Test disconnect, overflow, reconnect and restart with sequence numbers. Bound the backlog and allow for expiry. No Local reduces echoes on supported MQTT 5 subscriptions. Two bridges or a second forwarding mechanism between the same brokers can still create loops.

## NATS, Redis and Kafka protocol access

| Access path | How to configure it | Test and limitations |
|---|---|---|
| Native NATS | Set top-level `NATS: 4222`. Zero disables it. | Subscribe to `lab.*.temperature` in NATS and publish to `lab/oven1/temperature` in MQTT. `.` maps to `/`, `*` to `+` and `>` to `#`. Test names containing literal dots carefully. |
| [Redis protocol server](../redis-server.md) | Enable `Features.RedisServer` and `RedisServer.Enabled`. Set `Host`, `Port` and `RequireAuth` explicitly. | Map a unique `redisDbNumber` to an archive group. Test `SELECT`, `GET` and Pub/Sub with one MQTT topic. Verify `SetRetained` and `PublishQos` before sending commands. Limit scans with `KeysLimit`. |
| Kafka protocol server | Enable `Features.KafkaServer` and create a server device via `kafkaServer`. Configure bind and advertised host/port, streams and retention. | Use one stream per test filter. Verify clients can reach the advertised address. Test Fetch first with `allowWrite: false`. Check produce authorization, record keys and offsets before enabling writes. |
| Kafka client bridge | Enable `Features.Kafka`. Set bootstrap servers, group ID, payload format and direction on a Kafka client device. | Consume a test partition and verify the MQTT topic. For outbound traffic limit `outboundTopicFilters` and check the destination Kafka topic and record key. |

These interfaces implement selected protocol features. Check the commands or operations your client needs before replacing a dedicated server. Secure each listener independently and limit network reachability. A Kafka client device connects to an external cluster. A Kafka server device accepts connections from Kafka applications.

For Kafka bridge data exchange, `DEFAULT` uses a broker envelope. `JSON` carries an envelope with topic and metadata. `TEXT` and `BINARY` use record keys for topic routing and carry simpler payloads. Validate null keys, prefixing, rewrite expressions, timestamps and non-UTF-8 data with the selected client. Keep directional filters disjoint.

```graphql
mutation StageKafkaReader($node: String!) {
  kafkaServer {
    add(input: {
      name: "lab_streams", namespace: "lab", nodeId: $node, enabled: false,
      host: "127.0.0.1", port: 9092, advertisedHost: "127.0.0.1",
      streams: [{streamName: "temperatures", topicFilter: "lab/+/temperature",
                 retentionHours: 24, allowWrite: false}]
    }) { success errors }
  }
}
```

## Using NATS key-value buckets

With the NATS listener enabled, deploy an archive group with a last-value store. For example, `LabHistory` from the [history example](storage.md) appears as a JetStream KV bucket of that name. `lab.oven1.temperature` corresponds to MQTT `lab/oven1/temperature`. Configure the NATS CLI context to use this broker and an authorized account before testing.

```sh
nats kv ls
nats kv get LabHistory lab.oven1.temperature
nats kv watch LabHistory 'lab.*.temperature'
```

A watch delivers an initial snapshot and then live updates. A KV put becomes a retained MQTT publication, so it can also update other matching groups and consumers. Manage bucket definitions through archive groups. The KV interface exposes last values. Use the broker archive API for telemetry history. NATS headers on HPUB map to MQTT 5 user properties. A reply subject becomes a response topic, allowing a request to cross protocol boundaries.

See the [Redis server guide](../redis-server.md) to select a database, read a value and subscribe to the same MQTT channel.

## Choosing Kafka stream settings

A Kafka server stream associates `streamName` with `topicFilter`. Assign unique stream names and avoid ambiguous overlapping filters. Use `advertisedHost` and `advertisedPort` that clients can reach after the initial bootstrap connection. For each consumer group, record its offsets, compare lag with retention and verify how the client behaves when the requested offset has expired. Inspect `kafkaServers`, `kafkaConsumerGroups`, `kafkaTopicOffsets` and `kafkaMessages` in GraphQL.

A Kafka client bridge has a separate recovery path through the upstream cluster. Test a known record key, payload format and destination topic first. Only then add prefixing and regular expression rewrites. A successful connection with no traffic often means that a consumer group is already at the end of the topic, a partition belongs to another consumer or the payload format disagrees with the producer.

## Core industrial connectors

Enable the relevant feature and create a device on a node that can reach the source. Start with one read-only address. Subscribe to the destination namespace, move a test value, then compare the source timestamp, quality and type with the published payload. Only enable writes after testing access controls and confirming which component owns command execution.

| Feature and API | Setup and verification |
|---|---|
| `OpcUa`, `opcUaDevice` | Configure endpoint, security policy, identity and trust. Browse node IDs, add addresses, choose separate or grouped publishing and review `publishRaw`. Check monitored item quality, reconnect and certificate trust. |
| `OpcUaServer`, `opcUaServer` | Expose selected topics as an OPC UA address space. Configure endpoint and mappings, review client certificates via `opcUaServerCertificates`, then browse and read from a test client. |
| `Plc4x`, `plc4xDevice` | Choose a driver connection string and driver-specific addresses. Limit polling to the PLC's capacity. Verify signedness, scaling and scan time. |
| `WinCCOa`, `winCCOaDevice` | Map OA subscriptions to MQTT using the OA GraphQL endpoint. Test datapoint transformations on one result row. |
| `WinCCUa`, `winCCUaDevice` | Configure Unified connectivity, tags and alarms. Validate that tag names map to the intended namespace. |
| `SparkplugB`, `sparkplugBDecoder` | Decode Sparkplug B metrics. Capture birth messages before interpreting alias-based data and monitor rebirth after reconnects. |
| `I3xClient`, `i3xClient` | Connect an external I3X service and select objects to ingest. The local `I3x.Enabled` API is a separate service on port 3002 under `/i3x/v1`. |

## Core OPC UA client example

On the target Core node enable `Features.OpcUa`. Obtain the actual server endpoint, security policy, node ID and certificate trust requirements. The following example stages a disabled client for a test endpoint supporting `Basic256Sha256`. Supply the certificate-store password privately as a variable. Configure the authentication method required by the server before activation.

```graphql
mutation StageUaClient($node: String!, $endpoint: String!, $keyPassword: String!) {
  opcUaDevice {
    add(input: {
      name: "oven_ua", namespace: "opcua/oven1", nodeId: $node, enabled: false,
      config: {
        endpointUrl: $endpoint, securityPolicy: Basic256Sha256,
        subscriptionSamplingInterval: 1000, reconnectDelay: 5000,
        certificateConfig: {
          securityDir: "security", applicationName: "Oven telemetry",
          applicationUri: "urn:example:plant:oven-client",
          createSelfSigned: true, keystorePassword: $keyPassword,
          validateServerCertificate: true, autoAcceptServerCertificates: false
        }
      }
    }) { success errors }
  }
}
```

```graphql
mutation AddUaTemperature {
  opcUaDevice {
    addAddress(deviceName: "oven_ua", input: {
      address: "NodeId://ns=2;i=1001", topic: "temperature",
      publishMode: SEPARATE, writable: false, publishRaw: false
    }) { success errors }
  }
}
```

Replace the example numeric node with one from the server. Review and exchange trusted certificates, enable the device and subscribe to `opcua/oven1/temperature`. Look for `value`, `timestamp` and `status`. `publishRaw` emits text instead of the structured payload. With `BrowsePath://Objects/Factory/Line1/#` and `SEPARATE`, `removePath` can strip the fixed prefix while preserving the variable part. With `SINGLE` multiple leaves can update the same MQTT topic. The last update then replaces the previous current value.

Keep `writable` and write configuration disabled for telemetry. Where writes are authorized, distinguish a mapped writable topic from the connector's general `writeConfig`. The latter supports separate fire-and-forget and request/response prefixes. Limit access to the intended command subtree and verify responses against the equipment state.

## Core external sinks and communications

| Integration | Operational use |
|---|---|
| `JdbcLogger` | Validate JSON, map fields to SQL columns and batch inserts. Check JDBC driver availability, timestamp type and rejected rows. For Snowflake review the JDBC URL, role, warehouse, schema and batch size. |
| `InfluxDBLogger` | Write selected MQTT samples into a time-series destination. Check measurement, tags, field types and write failures. REST `/write/influx` performs the reverse ingestion task. |
| `TimeBaseLogger` | Configure a TimeBase destination and stream mapping. Confirm instrument identity, message type and timestamp conversion. |
| `Neo4j` | Store topic hierarchy or related data as a graph. Scope filters and inspect node counts before broadening ingestion. |
| `Telegram` | Connect a bot for notifications. Limit allowed chats, keep tokens private and control bursts from repeated alarms. |
| `Nats` or `Redis` | Create outbound client bridges to existing systems. Check direction, subject or key mapping and loop prevention separately from inbound listeners. |

## Core visual flows and schema enforcement

A flow class defines a reusable graph of nodes and connections. A flow instance deploys it with a particular identity and settings. Query `flowNodeTypes` for available implementations. Connect a narrow MQTT input to a transformation and a different output prefix. Save the class, deploy an instance on one node and publish a known sample. Check transform exceptions, instance status and output count. JavaScript transforms run through GraalVM. Keep input and output filters disjoint to prevent feedback.

Define a JSON schema with `topicSchemaPolicy` and test representative valid, missing-field and wrong-type payloads with `topicSchemaValidate`. Associate the policy with a topic filter using `topicNamespace`. Query `topicNamespaceMatch` before enabling enforcement. Verify how the selected mode treats existing producers. Use `dataCatalogTypes`, `dataCatalogInstances` and `dataCatalogRelations` for semantic metadata. Review inferred definitions from `inferDataCatalog` before persisting them.

## Core Redfish startup behavior

In this snapshot startup checks the Redfish feature before it publishes the enabled feature set. A cold start can therefore leave the Redfish listener absent even when the dashboard shows the feature. Check the service route and startup logs directly. For HMI synchronization set `HMI.Enabled`, `HMI.Path` and `HMI.SyncEnabled` explicitly.

## Core AI agents and external MCP servers

Configure an approved provider, then create an agent with a namespace, node, model and instructions. Choose manual, topic or scheduled activation. For a first test, use a manual trigger and a read-only context. Limit `inputTopics`, `allowedPublishTopics`, token budget, conversation window and tool iterations. Use separate input and output prefixes for topic triggers and agent-to-agent messaging. Review retained, current and historical context for sensitive information before allowing it to leave the broker.

`mcpServers` and `mcpServer` manage external tool servers used by agents. The broker's own `MCP.Enabled` service exposes broker tools to other clients. Audit these directions separately. Review `agents` and `agentStream` for activity. Disable triggers before changing prompts that can cause writes.

## Related guides

- [Persistence and history](storage.md)
- [YAML for services and feature flags](yaml-services.md)
- [GraphQL input objects](graphql-inputs.md)
- [MQTT Client Bridge](../mqtt-client.md)
- [Kafka Integration](../kafka.md)
- [NATS Integration](../nats.md)
- [OPC UA Integration](../opcua.md)
- [OPC UA Client](../opcua-client.md)
- [OPC UA Server](../opcua-server.md)
- [Neo4j Graph Database Integration](../neo4j.md)
- [Snowflake JDBC Logger Configuration](../snowflake.md)
- [WinCC OA Integration](../winccoa.md)
- [WinCC Unified Integration](../winccua.md)
- [Workflows (Flow Engine)](../workflows.md)
- [Flow Engine Runtime](../flow-engine.md)
- [AI Agents](../ai-agents.md)
