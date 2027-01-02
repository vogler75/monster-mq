# MonsterMQ Core · YAML for services and feature flags

[Manual](README.md) · Core 1.8.37

Paths use dots for nesting and `[]` for an item in a YAML sequence. Use nested mappings in the file. An em dash means unset, optional, conditional or no fixed value documented. Defaults are for omitted settings in this snapshot. Treat schema-only entries as compatibility notes. Verify effective behavior on the installed build. Keep credentials and key files private.

Core feature flags default on except VirtualTopicTrees. Some services also require a separate Enabled setting or a saved device. Treat Features.Hmi and HMI.Enabled as alternatives when turning HMI on. To disable HMI or Redfish, set both the feature and the service flag to false. Configure MCP.Enabled explicitly. Omit inherited store overrides. Keep the case of enum values.

The ArchiveGroups and KafkaServer sections document record fields from the configuration schema. In normal database-backed operation use the dashboard, GraphQL or supported import options to manage stored records. A YAML entry alone does not establish a deployed group or device.

## MonsterMQ Core configuration · Kafka

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Kafka.Servers` | string | — | Comma-separated list of Kafka bootstrap brokers (e.g. 'localhost:9092,kafka2:9092') |
| `Kafka.Bus.Enabled` | boolean | `false` | Route internal broker cluster traffic over Kafka instead of Hazelcast |
| `Kafka.Bus.Topic` | string | `monster` | Kafka topic used for inter-broker message exchange |
| `Kafka.Config` | object | — | Additional Kafka bus client settings. |

## MonsterMQ Core configuration · Zenoh

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Zenoh.Enabled` | boolean | `false` | Enable Zenoh publication federation transport |
| `Zenoh.Mode` | `client`, `peer` | `peer` | Peer uses multicast discovery without a locator. Client connects to the configured Zenoh endpoints |
| `Zenoh.Connect` | array | `[]` | Explicit Zenoh endpoints (e.g. tcp/router.example.org:7447). Required in client mode and optional in peer mode |
| `Zenoh.User` | string | — | User name for routers and peers that require one. Set together with Password. To accept connections, a peer also needs a file with all users in Config.transport.auth.usrpwd.dictionary_file |
| `Zenoh.Password` | string | — | Password of User. Use a TLS endpoint if the network is not trusted |
| `Zenoh.Config` | object | — | Additional settings in the format of the Zenoh configuration file, for example listen, scouting or transport. They are merged over the settings derived from this block. mode and connect.endpoints are not allowed here |
| `Zenoh.RequireConnection` | boolean | `false` | Stop the broker if the first attempt to open the Zenoh session fails. By default the broker starts without Zenoh and tries again in the background |
| `Zenoh.RemotePrefix` | string | `monstermq/mqtt` | Root namespace prefix for MQTT topics on the Zenoh network. Set to empty string to federate directly under all Zenoh keys. |
| `Zenoh.LocalPrefix` | string | — | Mount point prefix inside the local MQTT broker (e.g. data/zenoh). Matches complete topic levels and must not contain wildcards |
| `Zenoh.Allow` | array | `["#"]` | Topic filters allowed for Zenoh publication federation, limited to the topics below LocalPrefix |
| `Zenoh.Deny` | array | `["$SYS/#"]` | Topic filters blocked from Zenoh publication federation |
| `Zenoh.Deduplication.CacheSize` | integer ≥ 1 | `100000` | Maximum message fingerprints cached for deduplication |
| `Zenoh.Deduplication.TtlSeconds` | integer ≥ 1 | `300` | Time-to-live for deduplication fingerprints in seconds |
| `Zenoh.Publish.CongestionControl` | `QOS`, `DROP`, `BLOCK` | `QOS` | DROP: Zenoh discards messages if a link is congested. BLOCK: the sender waits. QOS: DROP for QoS 0 and BLOCK for QoS 1 and 2, but if the queue is full or messages wait for more than 9 seconds, slow nodes can lose these too |
| `Zenoh.Publish.MaxQueued` | integer ≥ 1 | `100000` | Maximum number of messages that wait for a slow or interrupted connection. Further ones are dropped. QoS 0 messages use at most half of it |
| `Zenoh.Publish.MaxQueuedMb` | integer ≥ 1 | `64` | Maximum size of the waiting messages in MB. QoS 0 messages use at most half of it |
| `Zenoh.Queries.MaxConcurrent` | integer ≥ 1 | `4` | Maximum number of Zenoh queries that read the message stores at the same time |
| `Zenoh.Queries.MaxQueued` | integer ≥ 1 | `100` | Maximum number of waiting Zenoh queries. Further ones are answered with an error |
| `Zenoh.Queries.MaxResults` | integer ≥ 1 | `10000` | Maximum number of topics in the reply to one Zenoh query. A reply that leaves out topics is marked as truncated |

## MonsterMQ Core configuration · RestApi

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `RestApi.Enabled` | boolean | `true` | Enable REST API endpoints on the HTTP server |

## MonsterMQ Core configuration · MCP

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `MCP.Enabled` | boolean | `false` | Enable MCP server HTTP endpoint for AI tool access |
| `MCP.Port` | integer 1–65535 | `3000` | HTTP listening port for MCP server |

## MonsterMQ Core configuration · Prometheus

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Prometheus.Enabled` | boolean | `false` | Enable Prometheus metrics exporter HTTP server |
| `Prometheus.Port` | integer 1–65535 | `3001` | Port for Prometheus metrics HTTP endpoint |
| `Prometheus.RawQueryLimit` | integer ≥ 1 | `10000` | Maximum number of raw records returned for fine-grained sub-minute step queries |

## MonsterMQ Core configuration · I3x

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `I3x.Enabled` | boolean | `false` | Enable I3X standardized manufacturing API server |
| `I3x.Port` | integer 1–65535 | `3002` | Port for I3X API HTTP endpoint |

## MonsterMQ Core configuration · Dashboard

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Dashboard.Enabled` | boolean | `true` | Enable serving the web dashboard UI |
| `Dashboard.Path` | string | — | Filesystem path to override dashboard files for live UI development. Leave empty to serve from embedded bundle. |

## MonsterMQ Core configuration · GraphQL

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `GraphQL.Enabled` | boolean | `true` | Start the management web server. |
| `GraphQL.Port` | integer 1–65535 | `4000` | Listening HTTP port for Web Dashboard and GraphQL API |
| `GraphQL.Path` | string | `/graphql` | HTTP route path for GraphQL queries, mutations, and WebSocket subscriptions |
| `GraphQL.CorsEnabled` | boolean | — | Schema entry only. The Core listener does not read this switch. Enforce origin policy at the proxy. |

## MonsterMQ Core configuration · GenAI

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `GenAI.Enabled` | boolean | `false` | Enable Generative AI providers and AI assistant features |
| `GenAI.Assistant.Provider` | `gemini`, `claude`, `openai`, `ollama`, `llamacpp`, `openrouter` | `gemini` | AI provider used by the assistant |
| `GenAI.Assistant.Model` | string | — | Specify a model available to your account. Core falls back to `GenAI.Model`, then the provider’s `Model` or `Deployment`. The schema example is not a runtime default. |
| `GenAI.Assistant.Temperature` | number 0.0–2.0 | `0.7` | Sampling temperature (0.0 to 2.0, lower = more deterministic, higher = creative) |
| `GenAI.Assistant.DocsPath` | string | `docs` | Local path to markdown documentation directory for RAG context |
| `GenAI.Providers.Gemini.Model` | string | — | Default model for Gemini when the caller omits one. |
| `GenAI.Providers.Claude.Model` | string | — | Default model for Claude when the caller omits one. |
| `GenAI.Providers.OpenAI.Model` | string | — | Default model for OpenAI when the caller omits one. |
| `GenAI.Providers.Ollama.Model` | string | — | Default model for Ollama when the caller omits one. |
| `GenAI.Providers.Gemini.ApiKey` | string | — | Google Gemini API key (e.g. '${GEMINI_API_KEY}') |
| `GenAI.Providers.Claude.ApiKey` | string | — | Anthropic API key (e.g. '${ANTHROPIC_API_KEY}') |
| `GenAI.Providers.OpenAI.ApiKey` | string | — | OpenAI API key (e.g. '${OPENAI_API_KEY}') |
| `GenAI.Providers.OpenAI.Endpoint` | string | — | Custom OpenAI-compatible endpoint URL (e.g. http://localhost:8080/v1) |
| `GenAI.Providers.OpenAI.TimeoutSeconds` | integer | — | HTTP request timeout in seconds |
| `GenAI.Providers.Ollama.BaseUrl` | string | `http://localhost:11434` | Ollama HTTP endpoint URL |
| `GenAI.Providers.Ollama.TimeoutSeconds` | integer | — | HTTP request timeout in seconds |
| `GenAI.Providers.LlamaCpp.Endpoint` | string | — | llama.cpp server endpoint (e.g. http://localhost:8080/v1) |
| `GenAI.Providers.LlamaCpp.Model` | string | — | Default model name |
| `GenAI.Providers.LlamaCpp.ApiKey` | string | — | Optional API Key |
| `GenAI.Providers.LlamaCpp.TimeoutSeconds` | integer | — | HTTP timeout in seconds |
| `GenAI.Providers.OpenRouter.Type` | `chat`, `decision` | `chat` | Provider operational type: 'chat' for conversational LLMs or 'decision' for System-1 decision models (e.g. Jev) |
| `GenAI.Providers.OpenRouter.ApiKey` | string | — | OpenRouter API key (e.g. '${OPENROUTER_API_KEY}') |
| `GenAI.Providers.OpenRouter.Model` | string | — | Default model name (e.g. 'anthropic/claude-3.5-sonnet' or 'typesafe/jev-1.13') |
| `GenAI.Providers.OpenRouter.Endpoint` | string | — | OpenRouter endpoint URL (default: https://openrouter.ai/api/v1) |
| `GenAI.Providers.OpenRouter.TimeoutSeconds` | integer | — | HTTP request timeout in seconds |

## MonsterMQ Core configuration · RedisServer

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `RedisServer.Enabled` | boolean | `false` | Enable Redis protocol adapter |
| `RedisServer.Host` | string | `0.0.0.0` | Network interface to bind to |
| `RedisServer.Port` | integer 0–65535 | `6379` | Redis port (default: 6379) |
| `RedisServer.RequireAuth` | boolean | `true` | Require authentication via AUTH command |
| `RedisServer.DefaultDb` | integer ≥ 0 | `0` | Default logical Redis DB index |
| `RedisServer.SetRetained` | boolean | `false` | Set MQTT RETAIN flag when writing via SET command |
| `RedisServer.PublishQos` | integer 0–2 | `0` | MQTT QoS level for SET publications |
| `RedisServer.KeysLimit` | integer ≥ 1 | `10000` | Maximum keys returned by KEYS command |

## MonsterMQ Core configuration · KafkaServer

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `KafkaServer.Enabled` | boolean | `false` | Enable Kafka protocol server |
| `KafkaServer.Host` | string | `0.0.0.0` | Network interface to bind to |
| `KafkaServer.Port` | integer 0–65535 | `9092` | Kafka protocol listening port (default: 9092) |
| `KafkaServer.Streams[].StreamName` | string | — | Kafka topic identifier |
| `KafkaServer.Streams[].TopicFilter` | string | — | Corresponding MQTT topic filter |
| `KafkaServer.Streams[].AllowWrite` | boolean | `true` | Allow Kafka producers to write to this stream |
| `KafkaServer.Streams[].StoreType` | string | — | Database store override for this stream |
| `KafkaServer.Streams[].RetentionHours` | integer | — | Retention window in hours |
| `KafkaServer.Streams[].RetentionDays` | integer ≥ 1 | `7` | Retention window in days |

## MonsterMQ Core configuration · Features

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Features.OpcUa` | boolean | `true` | OPC UA client device connector for industrial telemetry and PLC integration |
| `Features.OpcUaServer` | boolean | `true` | Embedded OPC UA server exposing MQTT topics as OPC UA nodes |
| `Features.MqttClient` | boolean | `true` | Outbound MQTT client bridge to remote cloud or edge brokers (AWS IoT, Azure, Mosquitto, MonsterMQ) |
| `Features.Kafka` | boolean | `true` | Apache Kafka client connector for streaming data to Kafka topics |
| `Features.Nats` | boolean | `true` | NATS client bridge for publishing and subscribing to NATS subjects |
| `Features.Redis` | boolean | `true` | Redis client bridge for pub/sub and key-value caching |
| `Features.RedisServer` | boolean | `true` | Redis-compatible protocol listener on port 6379 |
| `Features.KafkaServer` | boolean | `true` | Kafka-compatible protocol listener on port 9092 |
| `Features.Telegram` | boolean | `true` | Telegram bot connector for alarm notifications and interactive chat commands |
| `Features.WinCCOa` | boolean | `true` | WinCC Open Architecture client connector. |
| `Features.WinCCUa` | boolean | `true` | Siemens WinCC Unified integration via GraphQL WebSocket and Open Pipe |
| `Features.Plc4x` | boolean | `true` | Apache PLC4X industrial protocol driver (Siemens S7, Modbus, Allen-Bradley, Beckhoff ADS, BACnet) |
| `Features.Neo4j` | boolean | `true` | Neo4j graph database connector for knowledge graph and topology mapping |
| `Features.JdbcLogger` | boolean | `true` | Generic JDBC SQL logger for publishing telemetry into relational databases |
| `Features.InfluxDBLogger` | boolean | `true` | InfluxDB time-series database telemetry exporter |
| `Features.TimeBaseLogger` | boolean | `true` | EPAM TimeBase streaming database exporter |
| `Features.SparkplugB` | boolean | `true` | Eclipse Sparkplug B specification decoder and payload parser |
| `Features.FlowEngine` | boolean | `true` | Visual automation workflow and rule engine with JavaScript / Python script execution |
| `Features.Agents` | boolean | `true` | Autonomous AI agents for telemetry analysis and automated decision making |
| `Features.GenAi` | boolean | `true` | Generative AI provider connections (Gemini, Claude, OpenAI, Ollama, llama.cpp) |
| `Features.Mcp` | boolean | `true` | MCP feature flag. Check MCP.Enabled and the listener separately. |
| `Features.SchemaPolicy` | boolean | `true` | JSON Schema topic payload validation and schema enforcement policies |
| `Features.TopicNamespace` | boolean | `true` | Hierarchical topic namespace aliasing and multi-tenant isolation |
| `Features.DataCatalog` | boolean | `true` | Semantic object types, instances, relationships, and i3X mappings |
| `Features.DeviceImportExport` | boolean | `true` | JSON / YAML device and gateway configuration backup, import, and export |
| `Features.Zenoh` | boolean | `true` | Zenoh zero-overhead broker federation transport |
| `Features.Hmi` | boolean | `true` | Host custom HTML5 / SVG / JavaScript HMI dashboard views directly from the broker |
| `Features.I3xClient` | boolean | `true` | CESMII i3X standardized manufacturing client bridge |
| `Features.Redfish` | boolean | `true` | Enable the Redfish feature. Set Redfish.Enabled explicitly. |
| `Features.PythonScripts` | boolean | `true` | Standalone Python and Starlark script execution engine |
| `Features.VirtualTopicTrees` | boolean | `false` | Opt in to virtual topic projection. |

## MonsterMQ Core configuration · HMI

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `HMI.Enabled` | boolean | `false` | Activate HMI project hosting. Also check Features.Hmi. |
| `HMI.Path` | string | `set explicitly` | Filesystem directory for hosted projects. |
| `HMI.MountPath` | string | `/hmi` | Web route for HMI projects. |
| `HMI.SyncEnabled` | boolean | `true` | Enable bidirectional HMI file synchronization over MQTT |
| `HMI.SyncBaseTopic` | string | `monstermq/hmi/sync` | MQTT topic prefix for HMI file synchronization |

## MonsterMQ Core configuration · Redfish

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `Redfish.Enabled` | boolean | `true` | Service configuration default. See the startup caveat in the Core integration guide. |
| `Redfish.Port` | integer | `0` | Dedicated TCP port for Redfish REST. 0 to multiplex onto GraphQL/HTTP port (default 4000) |
| `Redfish.MountPath` | string | `/redfish/v1` | HTTP URL path prefix where Redfish APIs are mounted |
| `Redfish.DefaultChassisId` | string | `EdgeNode` | Chassis identifier exposed by Redfish. |
| `Redfish.DefaultSystemId` | string | `node name` | System identifier exposed by Redfish. |
| `Redfish.DefaultManagerId` | string | `monstermq` | Manager identifier exposed by Redfish. |
| `Redfish.AnonymousEnabled` | boolean | `true` | Allow anonymous Redfish access. |

## Related guides

- [YAML for listeners, security and storage](yaml-runtime.md)
- [PeerLink YAML settings](yaml-peerlink.md)
