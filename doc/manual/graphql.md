# MonsterMQ Core · GraphQL operations and custom scalars

[Manual](README.md) · Core 1.8.37

Use these signatures to look up fields in the schema shipped with this version. Wrap the selected fields in a GraphQL operation before sending them. Use Query for reads, Mutation for changes and Subscription for streams. A field returning an object requires a nested selection. For example, follow `Mutation.archiveGroup` to `ArchiveGroupMutations.create`, then look up `CreateArchiveGroupInput` and `ArchiveGroupResult`.

`!` means non-null. A non-null argument without a default is required. `[T!]` is a list of non-null items. `=` introduces a schema default. Some settings are applied later by resolvers. Check enabled features, target node, backend and caller permissions before use. A shared type or enum alone does not establish support for a backend or connector.

## MonsterMQ Core GraphQL Query · agent to currentValue

```text
agent(name: String!): Agent
agents(nodeId: String, enabled: Boolean, org: String, site: String, tags: [String!], tagFilterMode: String): [Agent!]!
aggregatedMessages(topics: [String!]!, interval: AggregationInterval!, startTime: String!, endTime: String!, functions: [AggregationFunction!] = [AVG], fields: [String!], archiveGroup: String = "Default"): AggregatedResult!
archiveGroup(name: String!): ArchiveGroupInfo
archiveGroups(enabled: Boolean, lastValTypeEquals: MessageStoreType, lastValTypeNotEquals: MessageStoreType): [ArchiveGroupInfo!]!
archiveStats(archiveGroup: String!, startTime: String, endTime: String): ArchiveStats
archivedMessages(topicFilter: String!, startTime: String, endTime: String, format: DataFormat = JSON, limit: Int = 100, archiveGroup: String = "Default", includeTopic: Boolean = true): [ArchivedMessage!]!
broker(nodeId: String): Broker
brokerConfig: BrokerConfig!
brokers: [Broker!]!
browseTopics(topic: String!, archiveGroup: String = "Default"): [Topic!]!
configuredProviders: [String!]!
currentUser: CurrentUser
currentValue(topic: String!, format: DataFormat = JSON, archiveGroup: String = "Default"): TopicValue
```

## MonsterMQ Core GraphQL Query · currentValues to genAiProvider

```text
currentValues(topicFilter: String!, format: DataFormat = JSON, limit: Int = 100, archiveGroup: String = "Default"): [TopicValue!]!
dataCatalogInstance(id: String!): DataCatalogInstance
dataCatalogInstances(typeId: String): [DataCatalogInstance!]!
dataCatalogRelations(sourceId: String, targetId: String, relationType: String): [DataCatalogRelation!]!
dataCatalogType(id: String!): DataCatalogType
dataCatalogTypes(namespace: String): [DataCatalogType!]!
databaseConnection(name: String!): DatabaseConnectionInfo
databaseConnectionNames(type: DatabaseConnectionType!): [String!]!
databaseConnections(type: DatabaseConnectionType): [DatabaseConnectionInfo!]!
exportHmiZip(name: String!): String!
flowClasses(name: String): [FlowClass!]!
flowInstances(flowClassId: String, nodeId: String, enabled: Boolean): [FlowInstance!]!
flowNodeTypes: [FlowNodeType!]!
genAiProvider(name: String!): GenAiProvider
```

## MonsterMQ Core GraphQL Query · genAiProviders to kafkaServer

```text
genAiProviders: [GenAiProvider!]!
genai: GenAiQuery
getDevices(names: [String!]): [Device!]!
hmi(name: String!): Hmi
hmiFiles(name: String!): [DashboardFile!]!
hmis(name: String, nodeId: String): [Hmi!]!
i3xClients(name: String, node: String): [I3xClient!]!
inferDataCatalog(topicPattern: String!, archiveGroup: String): DataCatalogProposal!
influxdbLoggers(name: String, node: String): [InfluxDBLogger!]!
jdbcLoggers(name: String, node: String): [JDBCLogger!]!
kafkaClients(name: String, node: String): [KafkaClient!]!
kafkaConsumerGroups: [KafkaConsumerGroupInfo!]!
kafkaMessages(serverName: String!, topic: String!, startOffset: Long, limit: Int): [KafkaMessageInfo!]!
kafkaServer(name: String!): KafkaServerInfo
```

## MonsterMQ Core GraphQL Query · kafkaServers to peerLink

```text
kafkaServers: [KafkaServerInfo!]!
kafkaTopicOffsets(serverName: String!, topic: String!): KafkaTopicOffsetInfo
mcpServer(name: String!): McpServer
mcpServers: [McpServer!]!
mqttClients(name: String, node: String): [MqttClient!]!
natsClients(name: String, node: String): [NatsClient!]!
neo4jClients(name: String, node: String): [Neo4jClient!]!
opcUaDevices(name: String, node: String): [OpcUaDevice!]!
opcUaServerCertificates(serverName: String!, trusted: Boolean): [OpcUaServerCertificate!]!
opcUaServers(name: String, node: String): [OpcUaServer!]!
opcuaNodeBrowse(serverId: String!, nodeId: String!): [OPCUANode!]!
opcuaNodeRead(serverId: String!, nodeId: String!): OPCUANodeDetail!
opcuaServers: [OPCUAServer!]!
peerLink: PeerLinkInfo!
```

## MonsterMQ Core GraphQL Query · plc4xClients to searchTopics

```text
plc4xClients(name: String, node: String): [Plc4xClient!]!
previewVirtualTopicTree(input: VirtualTopicTreeInput!, topicOrFilter: String!, operation: VirtualTopicOperation!): VirtualTopicPreviewResult!
redfishLiveSensors(chassisId: String): [RedfishSensorStatus!]!
redfishMapping(name: String!): RedfishMapping
redfishMappings: [RedfishMapping!]!
redisClients(name: String, node: String): [RedisClient!]!
retainedMessage(topic: String!, format: DataFormat = JSON): RetainedMessage
retainedMessages(topicFilter: String, format: DataFormat = JSON, limit: Int = 100): [RetainedMessage!]!
script(name: String!): Script
scriptDocumentation(language: String): String!
scriptLanguages: [ScriptLanguage!]!
scriptSkill(language: String): String!
scripts(name: String, nodeId: String): [Script!]!
searchTopics(pattern: String!, limit: Int = 100, archiveGroup: String = "Default"): [String!]!
```

## MonsterMQ Core GraphQL Query · session to validateVirtualTopicTree

```text
session(clientId: String!, nodeId: String): Session
sessions(nodeId: String, cleanSession: Boolean, connected: Boolean, clientId: String): [Session!]!
sparkplugBDecoders(name: String, node: String): [SparkplugBDecoder!]!
systemLogs(startTime: String, endTime: String, lastMinutes: Int, node: String, level: [String!], logger: String, sourceClass: String, sourceMethod: String, message: String, limit: Int = 100, orderByTime: OrderDirection = DESC): [SystemLogEntry!]!
telegramClients(name: String, node: String): [TelegramClient!]!
timebaseLoggers(name: String, node: String): [TimeBaseLogger!]!
topicNamespace(name: String!): TopicNamespace
topicNamespaceMatch(topic: String!): TopicNamespace
topicNamespaces: [TopicNamespace!]!
topicSchemaPolicies: [TopicSchemaPolicy!]!
topicSchemaPolicy(name: String!): TopicSchemaPolicy
topicSchemaValidate(policyName: String!, payload: String!): SchemaPolicyValidationResult!
users(username: String): [UserInfo!]!
validateVirtualTopicTree(input: VirtualTopicTreeInput!): VirtualTopicValidationResult!
```

## MonsterMQ Core GraphQL Query · virtualTopicTree to winCCUaClients

```text
virtualTopicTree(id: ID!): VirtualTopicTree
virtualTopicTrees: [VirtualTopicTree!]!
winCCOaClients(name: String, node: String): [WinCCOaClient!]!
winCCUaClients(name: String, node: String): [WinCCUaClient!]!
```

## MonsterMQ Core GraphQL Mutation · agent to kafkaServer

```text
agent: AgentMutations
archiveGroup: ArchiveGroupMutations!
dataCatalog: DataCatalogMutations
deleteRedfishMapping(name: String!): Boolean!
deleteVirtualTopicTree(id: ID!, expectedRevision: String!): VirtualTopicTreeMutationResult!
flow: FlowMutations
genAiProvider: GenAiProviderMutations
hmi: HmiMutations!
i3xClient: I3xClientMutations!
importDevices(configs: [DeviceInput!]!): ImportDeviceConfigResult!
influxdbLogger: InfluxDBLoggerMutations!
jdbcLogger: JDBCLoggerMutations!
kafkaClient: KafkaClientMutations!
kafkaServer: KafkaServerMutations!
```

## MonsterMQ Core GraphQL Mutation · login to saveVirtualTopicTree

```text
login(username: String!, password: String!): LoginResult
mcpServer: McpServerMutations
mqttClient: MqttClientMutations!
natsClient: NatsClientMutations!
neo4jClient: Neo4jClientMutations!
opcUaDevice: OpcUaDeviceMutations!
opcUaServer: OpcUaServerMutations!
plc4xDevice: Plc4xDeviceMutations!
publish(input: PublishInput!): PublishResult!
publishBatch(inputs: [PublishInput!]!): [PublishResult!]!
purgeQueuedMessages(clientId: String): PurgeResult!
redisClient: RedisClientMutations!
saveRedfishMapping(name: String!, config: RedfishMappingConfigInput!, enabled: Boolean): RedfishResult!
saveVirtualTopicTree(input: VirtualTopicTreeInput!, expectedRevision: String): VirtualTopicTreeMutationResult!
```

## MonsterMQ Core GraphQL Mutation · script to winCCUaDevice

```text
script: ScriptMutations!
session: SessionMutations!
sparkplugBDecoder: SparkplugBDecoderMutations!
telegramClient: TelegramClientMutations!
timebaseLogger: TimeBaseLoggerMutations!
toggleRedfishMapping(name: String!, enabled: Boolean!): RedfishResult!
topicNamespace: TopicNamespaceMutations!
topicSchemaPolicy: TopicSchemaPolicyMutations!
user: UserManagementMutations!
winCCOaDevice: WinCCOaDeviceMutations!
winCCUaDevice: WinCCUaDeviceMutations!
```

## MonsterMQ Core GraphQL Subscription · agentStream to topicUpdatesBulk

```text
agentStream(agentName: String!, taskId: String = "+", org: String = "default", site: String = "default"): AgentStreamChunk!
systemLogs(node: String = "+", level: [String!], logger: String, thread: Long, sourceClass: String, sourceMethod: String, message: String): SystemLogEntry!
topicUpdates(topicFilters: [String!]!, format: DataFormat = JSON): TopicUpdate!
topicUpdatesBulk(topicFilters: [String!]!, format: DataFormat = JSON, timeoutMs: Int! = 1000, maxSize: Int! = 100): TopicUpdateBulk!
```



## MonsterMQ Core GraphQL custom scalars

`JSON`, `Long`

## Related guides

- [Applications and automation](applications.md)
- [GraphQL input objects](graphql-inputs.md)
- [GraphQL enumerations](graphql-enums.md)
- [GraphQL result types and nested operations](graphql-results.md)
- [GraphQL API](../graphql.md)
