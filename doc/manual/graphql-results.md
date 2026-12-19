# MonsterMQ Core · GraphQL result types and nested operations

[Manual](README.md) · Core 1.8.37

See [GraphQL operations](graphql.md) for how to read these signatures and [application examples](applications.md) for executable requests.

## MonsterMQ Core · AclRuleInfo

```text
id: String!
username: String!
topicPattern: String!
canSubscribe: Boolean!
canPublish: Boolean!
priority: Int!
createdAt: String
```

## MonsterMQ Core · Agent

```text
name: String!
org: String!
site: String!
description: String
version: String!
tags: [String!]!
namespace: String!
nodeId: String!
enabled: Boolean!
skills: [AgentSkill!]!
inputTopics: [String!]!
outputTopics: [String!]!
allowedPublishTopics: [String!]!
triggerType: String!
cronExpression: String
cronIntervalMs: Long
cronPrompt: String
provider: String
providerName: String
model: String
endpoint: String
serviceVersion: String
systemPrompt: String
maxTokens: Int
temperature: Float
maxToolIterations: Int
memoryWindowSize: Int
stateEnabled: Boolean!
enableThinking: Boolean!
conversationLogEnabled: Boolean!
mcpServers: [String!]!
useMonsterMqMcp: Boolean!
defaultArchiveGroup: String!
contextLastvalTopics: JSON
contextRetainedTopics: [String!]!
contextHistoryQueries: [ContextHistoryQuery!]!
timezone: String
taskTimeoutSeconds: Long
subAgentsAllowAll: Boolean!
subAgents: [String!]!
visibleAgentTags: [String!]!
isolatedAgent: Boolean!
persistMemory: Boolean!
maxCallDepth: Int
streamingEnabled: Boolean!
contextMaxTokens: Int
ragEnabled: Boolean!
ragArchiveGroup: String!
ragTopics: [String!]!
ragLookbackSeconds: Long
ragRefreshSeconds: Long
ragMaxResults: Int
embeddingProvider: String
embeddingModel: String
createdAt: String!
updatedAt: String!
```

## MonsterMQ Core · AgentMutations

```text
create(input: AgentInput!): Agent!
update(name: String!, input: AgentInput!): Agent!
delete(name: String!): Boolean!
start(name: String!): Agent!
stop(name: String!): Agent!
```

## MonsterMQ Core · AgentSkill

```text
name: String!
description: String!
inputSchema: JSON
```

## MonsterMQ Core · AgentStreamChunk

```text
agent: String!
taskId: String!
seq: Long!
token: String!
done: Boolean!
error: String
topic: String!
timestamp: Long!
```

## MonsterMQ Core · AggregatedResult

```text
columns: [String!]!
rows: [[JSON]!]!
interval: AggregationInterval!
startTime: String!
endTime: String!
topicCount: Int!
rowCount: Int!
```

## MonsterMQ Core · ArchivedMessage

```text
topic: String!
payload: String!
format: DataFormat!
timestamp: Long!
qos: Int!
clientId: String
messageExpiryInterval: Long
contentType: String
responseTopic: String
payloadFormatIndicator: Boolean
userProperties: [UserProperty!]
```

## MonsterMQ Core · ArchiveGroupInfo

```text
name: String!
enabled: Boolean!
deployed: Boolean!
deploymentId: String
topicFilter: [String!]!
retainedOnly: Boolean!
lastValType: MessageStoreType!
archiveType: MessageArchiveType!
databaseConnectionName: String
redisDbNumber: Int
payloadFormat: PayloadFormat!
lastValRetention: String
archiveRetention: String
purgeInterval: String
queueType: String
queueSize: Int
bulkSize: Int
bulkTimeoutMs: Long
queueDiskPath: String
createdAt: String
updatedAt: String
lastValReadOnly: Boolean!
archiveReadOnly: Boolean!
connectionStatus: [NodeConnectionStatus!]!
metrics: [ArchiveGroupMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [ArchiveGroupMetrics!]!
```

## MonsterMQ Core · ArchiveGroupMetrics

```text
messagesOut: Float!
bufferSize: Int!
timestamp: String!
```

## MonsterMQ Core · ArchiveGroupMutations

```text
create(input: CreateArchiveGroupInput!): ArchiveGroupResult!
update(input: UpdateArchiveGroupInput!): ArchiveGroupResult!
delete(name: String!): ArchiveGroupResult!
enable(name: String!): ArchiveGroupResult!
disable(name: String!): ArchiveGroupResult!
createDatabaseConnection(input: CreateDatabaseConnectionInput!): DatabaseConnectionResult!
updateDatabaseConnection(input: UpdateDatabaseConnectionInput!): DatabaseConnectionResult!
deleteDatabaseConnection(name: String!): DatabaseConnectionResult!
```

## MonsterMQ Core · ArchiveGroupResult

```text
success: Boolean!
message: String
archiveGroup: ArchiveGroupInfo
```

## MonsterMQ Core · ArchiveStats

```text
minTimestamp: String
dailyCounts: [DailyCount!]!
```

## MonsterMQ Core · Broker

```text
nodeId: String!
version: String!
userManagementEnabled: Boolean!
anonymousEnabled: Boolean!
isLeader: Boolean!
isCurrent: Boolean!
enabledFeatures: [String!]!
metrics: [BrokerMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [BrokerMetrics!]!
sessions(cleanSession: Boolean, connected: Boolean, clientId: String): [Session!]!
```

## MonsterMQ Core · BrokerConfig

```text
nodeId: String!
version: String!
clustered: Boolean!
tcpPort: Int!
wsPort: Int!
tcpsPort: Int!
wssPort: Int!
natsPort: Int!
sessionStoreType: String!
retainedStoreType: String!
configStoreType: String!
userManagementEnabled: Boolean!
anonymousEnabled: Boolean!
postgresUrl: String!
postgresUser: String!
crateDbUrl: String!
crateDbUser: String!
questDbUrl: String!
questDbUser: String!
mongoDbUrl: String!
mongoDbDatabase: String!
sqlitePath: String!
kafkaServers: String!
```

## MonsterMQ Core · BrokerMetrics

```text
messagesIn: Float!
messagesOut: Float!
nodeSessionCount: Int!
clusterSessionCount: Int!
queuedMessagesCount: Long!
subscriptionCount: Int!
clientNodeMappingSize: Int!
topicNodeMappingSize: Int!
messageBusIn: Float!
messageBusOut: Float!
mqttClientIn: Float!
mqttClientOut: Float!
kafkaClientIn: Float!
kafkaClientOut: Float!
opcUaClientIn: Float!
opcUaClientOut: Float!
winCCOaClientIn: Float!
winCCUaClientIn: Float!
natsClientIn: Float!
natsClientOut: Float!
redisClientIn: Float!
redisClientOut: Float!
neo4jClientIn: Float!
timestamp: String!
```

## MonsterMQ Core · CertificateConfig

```text
securityDir: String!
applicationName: String!
applicationUri: String!
organization: String!
organizationalUnit: String!
localityName: String!
countryCode: String!
createSelfSigned: Boolean!
keystorePassword: String!
validateServerCertificate: Boolean!
autoAcceptServerCertificates: Boolean!
```

## MonsterMQ Core · CertificateManagementResult

```text
success: Boolean!
message: String
affectedCertificates: [OpcUaServerCertificate!]!
```

## MonsterMQ Core · ContextHistoryQuery

```text
archiveGroup: String!
topics: [String!]!
lastSeconds: Int!
interval: String!
function: String!
fields: [String!]!
decimals: Int
```

## MonsterMQ Core · CurrentUser

```text
username: String!
isAdmin: Boolean!
```

## MonsterMQ Core · DailyCount

```text
date: String!
count: Long!
```

## MonsterMQ Core · DashboardFile

```text
path: String!
sizeBytes: Long!
```

## MonsterMQ Core · DatabaseConnectionInfo

```text
name: String!
type: DatabaseConnectionType!
url: String!
username: String
database: String
schema: String
readOnly: Boolean!
createdAt: String
updatedAt: String
```

## MonsterMQ Core · DatabaseConnectionResult

```text
success: Boolean!
message: String
connection: DatabaseConnectionInfo
```

## MonsterMQ Core · DataCatalogInstance

```text
id: String!
typeId: String!
name: String!
baseTopic: String!
properties: JSON!
createdAt: String
updatedAt: String
```

## MonsterMQ Core · DataCatalogMutations

```text
saveType(input: DataCatalogTypeInput!): DataCatalogType!
deleteType(id: String!): Boolean!
saveInstance(input: DataCatalogInstanceInput!): DataCatalogInstance!
deleteInstance(id: String!): Boolean!
saveRelation(input: DataCatalogRelationInput!): DataCatalogRelation!
deleteRelation(sourceId: String!, targetId: String!, relationType: String!): Boolean!
exportCatalog(namespace: String): JSON!
importCatalog(data: JSON!): ImportDataCatalogResult!
```

## MonsterMQ Core · DataCatalogProposal

```text
types: [DataCatalogType!]!
instances: [DataCatalogInstance!]!
relations: [DataCatalogRelation!]!
topicsAnalyzed: Int!
summary: String
error: String
```

## MonsterMQ Core · DataCatalogRelation

```text
sourceId: String!
targetId: String!
relationType: String!
```

## MonsterMQ Core · DataCatalogType

```text
id: String!
namespace: String!
name: String!
description: String
structure: JSON!
topicPattern: String
createdAt: String
updatedAt: String
```

## MonsterMQ Core · Device

```text
name: String!
namespace: String!
nodeId: String!
config: JSON
enabled: Boolean!
type: String!
createdAt: String
updatedAt: String
```

## MonsterMQ Core · ExceptionInfo

```text
class: String!
message: String
stackTrace: String!
```

## MonsterMQ Core · FlowClass

```text
name: String!
namespace: String!
version: String!
description: String
nodes: [FlowNode!]!
connections: [FlowConnection!]!
createdAt: String!
updatedAt: String!
```

## MonsterMQ Core · FlowConnection

```text
fromNode: String!
fromOutput: String!
toNode: String!
toInput: String!
```

## MonsterMQ Core · FlowInputMapping

```text
nodeInput: String!
type: FlowInputType!
value: String!
```

## MonsterMQ Core · FlowInstance

```text
name: String!
namespace: String!
nodeId: String!
flowClassId: String!
inputMappings: [FlowInputMapping!]!
outputMappings: [FlowOutputMapping!]!
variables: JSON
enabled: Boolean!
status: FlowInstanceStatus
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
```

## MonsterMQ Core · FlowInstanceStatus

```text
running: Boolean!
lastExecution: String
executionCount: Long!
errorCount: Long!
lastError: String
subscribedTopics: [String!]!
```

## MonsterMQ Core · FlowMutations

```text
createClass(input: FlowClassInput!): FlowClass!
updateClass(name: String!, input: FlowClassInput!): FlowClass!
deleteClass(name: String!): Boolean!
createInstance(input: FlowInstanceInput!): FlowInstance!
updateInstance(name: String!, input: FlowInstanceInput!): FlowInstance!
deleteInstance(name: String!): Boolean!
enableInstance(name: String!): FlowInstance!
disableInstance(name: String!): FlowInstance!
reassignInstance(name: String!, nodeId: String!): FlowInstance!
testNode(flowClassName: String!, nodeId: String!, testInputs: JSON!): FlowTestResult!
```

## MonsterMQ Core · FlowNode

```text
id: String!
type: String!
name: String!
config: JSON!
inputs: [String!]!
outputs: [String!]!
language: String!
position: FlowPosition
```

## MonsterMQ Core · FlowNodeType

```text
type: String!
category: String!
description: String!
defaultInputs: [String!]!
defaultOutputs: [String!]!
configSchema: JSON!
icon: String
```

## MonsterMQ Core · FlowOutputMapping

```text
nodeOutput: String!
topic: String!
```

## MonsterMQ Core · FlowPosition

```text
x: Float!
y: Float!
```

## MonsterMQ Core · FlowTestResult

```text
success: Boolean!
outputs: JSON
logs: [String!]!
errors: [String!]!
executionTime: Int!
```

## MonsterMQ Core · GenAiProvider

```text
name: String!
type: String!
model: String
apiKey: String
endpoint: String
serviceVersion: String
baseUrl: String
temperature: Float!
maxTokens: Int
enabled: Boolean!
source: String!
createdAt: String!
updatedAt: String!
```

## MonsterMQ Core · GenAiProviderMutations

```text
create(name: String!, input: GenAiProviderInput!): GenAiProvider!
update(name: String!, input: GenAiProviderInput!): GenAiProvider!
delete(name: String!): Boolean!
```

## MonsterMQ Core · GenAiQuery

```text
generate(prompt: String!, context: String, docs: [String!]): GenAiResponse!
analyzeTopics(archiveGroup: String, topicPattern: String, topicData: [TopicDataInput!], question: String!, systemPrompt: String, maxTopics: Int, maxValueLength: Int, chatHistory: [ChatMessage!]): TopicAnalysisResponse!
proposeDataCatalog(archiveGroup: String, topicPattern: String!, prompt: String, maxTopics: Int): DataCatalogProposal!
```

## MonsterMQ Core · GenAiResponse

```text
response: String!
model: String
error: String
```

## MonsterMQ Core · Hmi

```text
name: String!
nodeId: String!
enabled: Boolean!
config: HmiConfig!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
fileCount: Int
sizeBytes: Long
```

## MonsterMQ Core · HmiConfig

```text
urlPath: String!
isMain: Boolean!
title: String
description: String
entryPoint: String
```

## MonsterMQ Core · HmiMutations

```text
create(input: HmiInput!): HmiResult!
update(name: String!, input: HmiInput!): HmiResult!
delete(name: String!): HmiResult!
start(name: String!): HmiResult!
stop(name: String!): HmiResult!
toggle(name: String!, enabled: Boolean!): HmiResult!
reassign(name: String!, nodeId: String!): HmiResult!
uploadZip(name: String!, zipBase64: String!, setAsMain: Boolean): HmiResult!
```

## MonsterMQ Core · HmiResult

```text
hmi: Hmi
success: Boolean!
message: String
```

## MonsterMQ Core · I3xAddress

```text
elementId: String!
topic: String!
maxDepth: Int!
retained: Boolean!
qos: Int!
messageFormat: I3xMessageFormat!
removePath: Boolean!
description: String!
```

## MonsterMQ Core · I3xClient

```text
name: String!
namespace: String!
nodeId: String!
config: I3xConnectionConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [I3xClientMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [I3xClientMetrics!]!
```

## MonsterMQ Core · I3xClientMetrics

```text
messagesIn: Float!
connected: Boolean!
timestamp: String!
```

## MonsterMQ Core · I3xClientMutations

```text
create(input: I3xClientInput!): I3xClientResult!
update(name: String!, input: I3xClientInput!): I3xClientResult!
delete(name: String!): Boolean!
start(name: String!): I3xClientResult!
stop(name: String!): I3xClientResult!
toggle(name: String!, enabled: Boolean!): I3xClientResult!
reassign(name: String!, nodeId: String!): I3xClientResult!
addAddress(deviceName: String!, input: I3xAddressInput!): I3xClientResult!
updateAddress(deviceName: String!, elementId: String!, input: I3xAddressInput!): I3xClientResult!
deleteAddress(deviceName: String!, elementId: String!): I3xClientResult!
```

## MonsterMQ Core · I3xClientResult

```text
success: Boolean!
client: I3xClient
errors: [String!]!
```

## MonsterMQ Core · I3xConnectionConfig

```text
url: String!
authType: I3xAuthType!
username: String
password: String
token: String
headers: [I3xHeader!]!
clientId: String!
reconnectDelay: Long!
connectionTimeout: Long!
addresses: [I3xAddress!]!
```

## MonsterMQ Core · I3xHeader

```text
key: String!
value: String!
```

## MonsterMQ Core · ImportDataCatalogResult

```text
success: Boolean!
typesImported: Int!
instancesImported: Int!
relationsImported: Int!
failed: Int!
errors: [String!]!
```

## MonsterMQ Core · ImportDeviceConfigResult

```text
success: Boolean!
imported: Int!
failed: Int!
total: Int!
errors: [String!]!
```

## MonsterMQ Core · InfluxDBLogger

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
config: InfluxDBLoggerConfig!
metrics: InfluxDBLoggerMetrics
isLocal: Boolean!
```

## MonsterMQ Core · InfluxDBLoggerConfig

```text
endpointUrl: String!
authType: String!
username: String
org: String
bucket: String
db: String
influxTags: [String!]!
topicFilters: [String!]!
tableName: String
tableNameJsonPath: String
topicNameColumn: String
payloadFormat: String!
jsonSchema: JSON!
queueType: String!
queueSize: Int!
diskPath: String!
bulkSize: Int!
bulkTimeoutMs: Long!
reconnectDelayMs: Long!
headers: JSON!
```

## MonsterMQ Core · InfluxDBLoggerMetrics

```text
messagesIn: Float
messagesValidated: Float
messagesWritten: Float
messagesSkipped: Float
validationErrors: Float
writeErrors: Float
queueSize: Int
queueCapacity: Int
queueFull: Boolean
connected: Boolean
```

## MonsterMQ Core · InfluxDBLoggerMutationResponse

```text
success: Boolean!
logger: InfluxDBLogger
errors: [String!]!
```

## MonsterMQ Core · InfluxDBLoggerMutations

```text
create(input: InfluxDBLoggerInput!): InfluxDBLoggerMutationResponse!
update(name: String!, input: InfluxDBLoggerInput!): InfluxDBLoggerMutationResponse!
delete(name: String!): Boolean!
toggle(name: String!, enabled: Boolean!): Boolean!
reassign(name: String!, nodeId: String!): Boolean!
```

## MonsterMQ Core · JDBCLogger

```text
name: String!
namespace: String!
nodeId: String!
config: JDBCLoggerConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [JDBCLoggerMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [JDBCLoggerMetrics!]!
```

## MonsterMQ Core · JDBCLoggerConfig

```text
databaseType: JDBCLoggerDatabaseType!
jdbcUrl: String!
username: String!
topicFilters: [String!]!
tableName: String
tableNameJsonPath: String
topicNameColumn: String
payloadFormat: JDBCLoggerPayloadFormat!
jsonSchema: JSON!
queueType: JDBCLoggerQueueType!
queueSize: Int!
diskPath: String!
bulkSize: Int!
bulkTimeoutMs: Long!
reconnectDelayMs: Long!
autoCreateTable: Boolean!
dbSpecificConfig: JSON
```

## MonsterMQ Core · JDBCLoggerMetrics

```text
messagesIn: Float!
messagesValidated: Float!
messagesSkipped: Float!
messagesWritten: Float!
validationErrors: Float!
writeErrors: Float!
queueSize: Int!
queueCapacity: Int!
queueFull: Boolean!
timestamp: String!
```

## MonsterMQ Core · JDBCLoggerMutations

```text
create(input: JDBCLoggerInput!): JDBCLoggerResult!
update(name: String!, input: JDBCLoggerInput!): JDBCLoggerResult!
delete(name: String!): Boolean!
start(name: String!): JDBCLoggerResult!
stop(name: String!): JDBCLoggerResult!
toggle(name: String!, enabled: Boolean!): JDBCLoggerResult!
reassign(name: String!, nodeId: String!): JDBCLoggerResult!
```

## MonsterMQ Core · JDBCLoggerResult

```text
success: Boolean!
logger: JDBCLogger
errors: [String!]!
```

## MonsterMQ Core · KafkaClient

```text
name: String!
namespace: String!
nodeId: String!
config: KafkaClientConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [KafkaClientMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [KafkaClientMetrics!]!
```

## MonsterMQ Core · KafkaClientConfig

```text
bootstrapServers: String!
groupId: String!
payloadFormat: KafkaPayloadFormat!
extraConsumerConfig: JSON
reconnectDelayMs: Long!
destinationTopicPrefix: String
topicKeyRegex: String
topicKeyReplacement: String
inboundEnabled: Boolean!
outboundEnabled: Boolean!
outboundTopicFilters: [String!]!
outboundKafkaTopic: String
extraProducerConfig: JSON
outboundTopicKeyRegex: String
outboundTopicKeyReplacement: String
```

## MonsterMQ Core · KafkaClientMetrics

```text
messagesIn: Float!
messagesOut: Float!
timestamp: String!
```

## MonsterMQ Core · KafkaClientMutations

```text
create(input: KafkaClientInput!): KafkaClientResult!
update(name: String!, input: KafkaClientInput!): KafkaClientResult!
delete(name: String!): Boolean!
start(name: String!): KafkaClientResult!
stop(name: String!): KafkaClientResult!
toggle(name: String!, enabled: Boolean!): KafkaClientResult!
reassign(name: String!, nodeId: String!): KafkaClientResult!
```

## MonsterMQ Core · KafkaClientResult

```text
success: Boolean!
client: KafkaClient
errors: [String!]!
```

## MonsterMQ Core · KafkaConsumerGroupInfo

```text
groupId: String!
topics: [String!]!
lastCommitTime: String!
lag: Long!
```

## MonsterMQ Core · KafkaMessageInfo

```text
offset: Long!
topic: String!
partition: Int!
timestamp: String!
key: String
value: String
size: Int!
```

## MonsterMQ Core · KafkaServerInfo

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
host: String!
port: Int!
advertisedHost: String
advertisedPort: Int
storeType: String
streams: [KafkaStreamMappingInfo!]!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
status: String!
```

## MonsterMQ Core · KafkaServerMutations

```text
add(input: KafkaServerInput!): KafkaServerResult!
update(name: String!, input: KafkaServerInput!): KafkaServerResult!
delete(name: String!): Boolean!
toggle(name: String!, enabled: Boolean!): KafkaServerResult!
reassign(name: String!, nodeId: String!): KafkaServerResult!
deleteConsumerGroup(groupId: String!): Boolean!
```

## MonsterMQ Core · KafkaServerResult

```text
success: Boolean!
server: KafkaServerInfo
errors: [String!]!
```

## MonsterMQ Core · KafkaStreamMappingInfo

```text
streamName: String!
topicFilter: String!
retentionHours: Int!
storeType: String
allowWrite: Boolean!
```

## MonsterMQ Core · KafkaTopicOffsetInfo

```text
topic: String!
earliestOffset: Long!
latestOffset: Long!
```

## MonsterMQ Core · LoginResult

```text
success: Boolean!
token: String
message: String
username: String
isAdmin: Boolean!
```

## MonsterMQ Core · McpServer

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
url: String!
transport: String!
createdAt: String!
updatedAt: String!
```

## MonsterMQ Core · McpServerMutations

```text
create(input: McpServerInput!): McpServer!
update(name: String!, input: McpServerInput!): McpServer!
delete(name: String!): Boolean!
```

## MonsterMQ Core · MonitoringParameters

```text
bufferSize: Int!
samplingInterval: Float!
discardOldest: Boolean!
monitoredItemsBatchSize: Int!
```

## MonsterMQ Core · MqttClient

```text
name: String!
namespace: String!
nodeId: String!
config: MqttClientConnectionConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [MqttClientMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [MqttClientMetrics!]!
```

## MonsterMQ Core · MqttClientAddress

```text
mode: String!
remoteTopic: String!
localTopic: String!
removePath: Boolean!
qos: Int
noLocal: Boolean
retainHandling: Int
retainAsPublished: Boolean
messageExpiryInterval: Long
contentType: String
responseTopicPattern: String
payloadFormatIndicator: Boolean
userProperties: [UserProperty!]
```

## MonsterMQ Core · MqttClientConnectionConfig

```text
brokerUrl: String!
username: String
clientId: String!
cleanSession: Boolean!
keepAlive: Int!
reconnectDelay: Long!
connectionTimeout: Long!
addresses: [MqttClientAddress!]!
bufferEnabled: Boolean!
bufferImplementation: String!
bufferSize: Int!
persistBuffer: Boolean!
deleteOldestMessages: Boolean!
sslVerifyCertificate: Boolean!
protocolVersion: Int
sessionExpiryInterval: Long
receiveMaximum: Int
maximumPacketSize: Long
topicAliasMaximum: Int
tlsCaCertPath: String
tlsClientCertPath: String
tlsClientKeyPath: String
tlsClientKeyPasswordSet: Boolean!
tlsClientKeyFormat: String!
tlsAlpnProtocols: [String!]
tlsServerName: String
```

## MonsterMQ Core · MqttClientMetrics

```text
messagesIn: Float!
messagesOut: Float!
timestamp: String!
```

## MonsterMQ Core · MqttClientMutations

```text
create(input: MqttClientInput!): MqttClientResult!
update(name: String!, input: MqttClientInput!): MqttClientResult!
delete(name: String!): Boolean!
start(name: String!): MqttClientResult!
stop(name: String!): MqttClientResult!
toggle(name: String!, enabled: Boolean!): MqttClientResult!
reassign(name: String!, nodeId: String!): MqttClientResult!
addAddress(deviceName: String!, input: MqttClientAddressInput!): MqttClientResult!
updateAddress(deviceName: String!, remoteTopic: String!, input: MqttClientAddressInput!): MqttClientResult!
deleteAddress(deviceName: String!, remoteTopic: String!): MqttClientResult!
```

## MonsterMQ Core · MqttClientResult

```text
success: Boolean!
client: MqttClient
errors: [String!]!
```

## MonsterMQ Core · MqttSubscription

```text
topicFilter: String!
qos: Int!
noLocal: Boolean
retainHandling: Int
retainAsPublished: Boolean
```

## MonsterMQ Core · NatsClient

```text
name: String!
namespace: String!
nodeId: String!
config: NatsClientConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [NatsClientMetrics!]!
```

## MonsterMQ Core · NatsClientAddress

```text
mode: NatsClientMode!
natsSubject: String!
mqttTopic: String!
qos: Int!
autoConvert: Boolean!
removePath: Boolean!
```

## MonsterMQ Core · NatsClientConfig

```text
servers: [String!]!
authType: NatsAuthType!
username: String
tlsCaCertPath: String
tlsVerify: Boolean!
connectTimeoutMs: Long!
reconnectDelayMs: Long!
maxReconnectAttempts: Int!
useJetStream: Boolean!
streamName: String
consumerDurableName: String
addresses: [NatsClientAddress!]!
```

## MonsterMQ Core · NatsClientMetrics

```text
messagesIn: Float!
messagesOut: Float!
errors: Float!
timestamp: String!
```

## MonsterMQ Core · NatsClientMutations

```text
create(input: NatsClientInput!): NatsClientResult!
update(name: String!, input: NatsClientInput!): NatsClientResult!
delete(name: String!): Boolean!
start(name: String!): NatsClientResult!
stop(name: String!): NatsClientResult!
toggle(name: String!, enabled: Boolean!): NatsClientResult!
reassign(name: String!, nodeId: String!): NatsClientResult!
addAddress(deviceName: String!, input: NatsClientAddressInput!): NatsClientResult!
updateAddress(deviceName: String!, natsSubject: String!, input: NatsClientAddressInput!): NatsClientResult!
deleteAddress(deviceName: String!, natsSubject: String!): NatsClientResult!
```

## MonsterMQ Core · NatsClientResult

```text
success: Boolean!
client: NatsClient
errors: [String!]!
```

## MonsterMQ Core · Neo4jClient

```text
name: String!
namespace: String!
nodeId: String!
config: Neo4jClientConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [Neo4jClientMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [Neo4jClientMetrics!]!
```

## MonsterMQ Core · Neo4jClientConfig

```text
url: String!
username: String!
password: String
topicFilters: [String!]!
queueSize: Int!
batchSize: Int!
reconnectDelayMs: Long!
maxChangeRateSeconds: Int!
```

## MonsterMQ Core · Neo4jClientMetrics

```text
messagesIn: Float!
messagesWritten: Float!
messagesSuppressed: Float!
errors: Float!
pathQueueSize: Int!
messagesInRate: Float!
messagesWrittenRate: Float!
timestamp: String!
```

## MonsterMQ Core · Neo4jClientMutations

```text
create(input: Neo4jClientInput!): Neo4jClientResult!
update(name: String!, input: Neo4jClientInput!): Neo4jClientResult!
delete(name: String!): Boolean!
start(name: String!): Neo4jClientResult!
stop(name: String!): Neo4jClientResult!
toggle(name: String!, enabled: Boolean!): Neo4jClientResult!
reassign(name: String!, nodeId: String!): Neo4jClientResult!
```

## MonsterMQ Core · Neo4jClientResult

```text
success: Boolean!
client: Neo4jClient
errors: [String!]!
```

## MonsterMQ Core · NodeConnectionStatus

```text
nodeId: String!
messageArchive: Boolean
lastValueStore: Boolean
error: String
timestamp: Long!
```

## MonsterMQ Core · OpcUaAddress

```text
address: String!
topic: String!
publishMode: OpcUaPublishMode!
removePath: Boolean!
writable: Boolean!
publishRaw: Boolean!
```

## MonsterMQ Core · OpcUaConnectionConfig

```text
endpointUrl: String!
updateEndpointUrl: Boolean!
securityPolicy: SecurityPolicy!
username: String
password: String
subscriptionSamplingInterval: Float!
keepAliveFailuresAllowed: Int!
reconnectDelay: Long!
connectionTimeout: Long!
requestTimeout: Long!
monitoringParameters: MonitoringParameters!
addresses: [OpcUaAddress!]!
certificateConfig: CertificateConfig!
writeConfig: OpcUaWriteConfig!
```

## MonsterMQ Core · OpcUaDevice

```text
name: String!
namespace: String!
nodeId: String!
config: OpcUaConnectionConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [OpcUaDeviceMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int, limit: Int = 100): [OpcUaDeviceMetrics!]!
```

## MonsterMQ Core · OpcUaDeviceMetrics

```text
messagesIn: Float!
messagesOut: Float!
timestamp: String!
```

## MonsterMQ Core · OpcUaDeviceMutations

```text
add(input: OpcUaDeviceInput!): OpcUaDeviceResult!
update(name: String!, input: OpcUaDeviceInput!): OpcUaDeviceResult!
delete(name: String!): Boolean!
toggle(name: String!, enabled: Boolean!): OpcUaDeviceResult!
reassign(name: String!, nodeId: String!): OpcUaDeviceResult!
addAddress(deviceName: String!, input: OpcUaAddressInput!): OpcUaDeviceResult!
deleteAddress(deviceName: String!, address: String!): OpcUaDeviceResult!
```

## MonsterMQ Core · OpcUaDeviceResult

```text
success: Boolean!
device: OpcUaDevice
errors: [String!]!
```

## MonsterMQ Core · OPCUANode

```text
nodeId: String!
browseName: String!
displayName: String!
nodeClass: String!
description: String
dataType: String
value: String
hasChildren: Boolean!
writable: Boolean!
timestamp: String
```

## MonsterMQ Core · OPCUANodeDetail

```text
nodeId: String!
browseName: String!
displayName: String!
nodeClass: String!
description: String
dataType: String
value: String
hasChildren: Boolean!
writable: Boolean!
timestamp: String
```

## MonsterMQ Core · OpcUaServer

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
port: Int!
path: String!
hostname: String
bindAddress: String
namespaceIndex: Int!
namespaceUri: String!
addresses: [OpcUaServerAddress!]!
security: OpcUaServerSecurity!
bufferSize: Int!
updateInterval: Long!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
status: OpcUaServerStatus
trustedCertificates: [OpcUaServerCertificate!]!
untrustedCertificates: [OpcUaServerCertificate!]!
```

## MonsterMQ Core · OPCUAServer

```text
id: String!
name: String!
endpoint: String!
enabled: Boolean!
connected: Boolean!
```

## MonsterMQ Core · OpcUaServerAddress

```text
mqttTopic: String!
displayName: String
browseName: String
description: String
dataType: OpcUaServerDataType!
accessLevel: OpcUaServerAccessLevel!
unit: String
```

## MonsterMQ Core · OpcUaServerCertificate

```text
serverName: String!
fingerprint: String!
subject: String!
issuer: String!
validFrom: String!
validTo: String!
trusted: Boolean!
filePath: String!
firstSeen: String!
```

## MonsterMQ Core · OpcUaServerInfo

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
port: Int!
path: String!
hostname: String
bindAddress: String
namespaceIndex: Int!
namespaceUri: String!
addresses: [OpcUaServerAddress!]!
security: OpcUaServerSecurityInfo!
bufferSize: Int!
updateInterval: Long!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
status: OpcUaServerStatus
```

## MonsterMQ Core · OpcUaServerMutations

```text
add(input: OpcUaServerInput!): OpcUaServerResult!
update(name: String!, input: OpcUaServerInput!): OpcUaServerResult!
toggle(name: String!, enabled: Boolean!): OpcUaServerResult!
reassign(name: String!, nodeId: String!): OpcUaServerResult!
create(config: OpcUaServerConfigInput!): OpcUaServerOperationResult!
start(serverName: String!, nodeId: String): OpcUaServerOperationResult!
stop(serverName: String!, nodeId: String): OpcUaServerOperationResult!
delete(serverName: String!): OpcUaServerOperationResult!
addAddress(serverName: String!, address: OpcUaServerAddressInput!): OpcUaServerOperationResult!
removeAddress(serverName: String!, mqttTopic: String!): OpcUaServerOperationResult!
trustCertificates(serverName: String!, fingerprints: [String!]!): CertificateManagementResult!
deleteCertificates(serverName: String!, fingerprints: [String!]!): CertificateManagementResult!
```

## MonsterMQ Core · OpcUaServerOperationResult

```text
success: Boolean!
message: String
```

## MonsterMQ Core · OpcUaServerResult

```text
success: Boolean!
server: OpcUaServerInfo
errors: [String!]!
```

## MonsterMQ Core · OpcUaServerSecurity

```text
securityPolicies: [String!]!
allowAnonymous: Boolean!
allowUnencrypted: Boolean!
certificateDir: String!
createSelfSigned: Boolean!
keystorePath: String!
certificateAlias: String!
requireAuthentication: Boolean!
```

## MonsterMQ Core · OpcUaServerSecurityInfo

```text
securityPolicies: [String!]!
allowAnonymous: Boolean!
allowUnencrypted: Boolean!
certificateDir: String!
createSelfSigned: Boolean!
keystorePath: String!
certificateAlias: String!
requireAuthentication: Boolean!
```

## MonsterMQ Core · OpcUaServerStatus

```text
serverName: String!
nodeId: String!
status: OpcUaServerStatusEnum!
port: Int
boundAddresses: [String!]!
endpointUrl: String
activeConnections: Int!
nodeCount: Int!
error: String
lastUpdated: String!
```

## MonsterMQ Core · OpcUaWriteConfig

```text
enabled: Boolean!
requestResponseEnabled: Boolean!
topicPrefix: String!
requestTopicPrefix: String!
responseTopicPrefix: String!
qos: Int!
writeTimeout: Long!
```

## MonsterMQ Core · PeerLinkInfo

```text
enabled: Boolean!
nodeId: String!
listen: String
tls: Boolean!
brokerType: String!
brokerVersion: String!
protocolVersion: String!
peers: [PeerLinkPeer!]!
status: JSON
```

## MonsterMQ Core · PeerLinkPeer

```text
nodeId: String!
address: String
pull: Boolean!
serve: Boolean!
interest: String!
pullState: String
serveState: String
remote: String
lastError: String
brokerType: String
brokerVersion: String
protocolVersion: String
source: JSON
consumer: JSON
```

## MonsterMQ Core · Plc4xAddress

```text
name: String!
address: String!
topic: String!
qos: Int!
retained: Boolean!
scalingFactor: Float
offset: Float
deadband: Float
publishOnChange: Boolean!
mode: Plc4xAddressMode!
enabled: Boolean!
jsonPath: String
publishFormat: Plc4xPublishFormat!
```

## MonsterMQ Core · Plc4xClient

```text
name: String!
namespace: String!
nodeId: String!
config: Plc4xConnectionConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [Plc4xDeviceMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [Plc4xDeviceMetrics!]!
```

## MonsterMQ Core · Plc4xClientResult

```text
success: Boolean!
client: Plc4xClient
errors: [String!]!
```

## MonsterMQ Core · Plc4xConnectionConfig

```text
protocol: Plc4xProtocol!
connectionString: String!
pollingInterval: Long!
reconnectDelay: Long!
addresses: [Plc4xAddress!]!
enabled: Boolean!
```

## MonsterMQ Core · Plc4xDeviceMetrics

```text
messagesInRate: Float!
connected: Boolean!
timestamp: String!
```

## MonsterMQ Core · Plc4xDeviceMutations

```text
create(input: Plc4xClientInput!): Plc4xClientResult!
update(name: String!, input: Plc4xClientInput!): Plc4xClientResult!
delete(name: String!): Boolean!
start(name: String!): Plc4xClientResult!
stop(name: String!): Plc4xClientResult!
toggle(name: String!, enabled: Boolean!): Plc4xClientResult!
reassign(name: String!, nodeId: String!): Plc4xClientResult!
addAddress(deviceName: String!, input: Plc4xAddressInput!): Plc4xClientResult!
updateAddress(deviceName: String!, address: String!, input: Plc4xAddressInput!): Plc4xClientResult!
deleteAddress(deviceName: String!, addressName: String!): Plc4xClientResult!
```

## MonsterMQ Core · PublishResult

```text
success: Boolean!
topic: String!
timestamp: Long!
error: String
```

## MonsterMQ Core · PurgeResult

```text
success: Boolean!
message: String
deletedCount: Long!
```

## MonsterMQ Core · RedfishMapping

```text
name: String!
nodeId: String!
enabled: Boolean!
config: RedfishMappingConfig!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
```

## MonsterMQ Core · RedfishMappingConfig

```text
topicPrefix: String!
topicFilters: [String!]!
chassisId: String
defaultReadingType: String
defaultReadingUnits: String
thresholds: RedfishThresholds
jsonSchema: JSON!
```

## MonsterMQ Core · RedfishResult

```text
redfish: RedfishMapping
success: Boolean!
message: String
```

## MonsterMQ Core · RedfishSensorStatus

```text
id: String!
name: String!
chassisId: String!
topic: String!
reading: Float!
readingType: String!
readingUnits: String!
health: String!
state: String!
lastUpdated: String!
```

## MonsterMQ Core · RedfishThresholds

```text
upperCaution: Float
upperCritical: Float
lowerCaution: Float
lowerCritical: Float
```

## MonsterMQ Core · RedisClient

```text
name: String!
namespace: String!
nodeId: String!
config: RedisClientConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [RedisClientMetrics!]!
```

## MonsterMQ Core · RedisClientAddress

```text
mode: RedisClientMode!
redisChannel: String!
mqttTopic: String!
qos: Int!
usePatternSubscribe: Boolean!
usePatternMatch: Boolean!
kvPollIntervalMs: Long
publishOnChangeOnly: Boolean!
removePath: Boolean!
```

## MonsterMQ Core · RedisClientConfig

```text
host: String!
port: Int!
database: Int!
useSsl: Boolean!
sslTrustAll: Boolean!
connectionString: String
maxPoolSize: Int!
reconnectDelayMs: Long!
maxReconnectAttempts: Int!
loopPrevention: Boolean!
addresses: [RedisClientAddress!]!
```

## MonsterMQ Core · RedisClientMetrics

```text
messagesIn: Float!
messagesOut: Float!
errors: Float!
timestamp: String!
```

## MonsterMQ Core · RedisClientMutations

```text
create(input: RedisClientInput!): RedisClientResult!
update(name: String!, input: RedisClientInput!): RedisClientResult!
delete(name: String!): Boolean!
start(name: String!): RedisClientResult!
stop(name: String!): RedisClientResult!
toggle(name: String!, enabled: Boolean!): RedisClientResult!
reassign(name: String!, nodeId: String!): RedisClientResult!
addAddress(deviceName: String!, input: RedisClientAddressInput!): RedisClientResult!
updateAddress(deviceName: String!, redisChannel: String!, input: RedisClientAddressInput!): RedisClientResult!
deleteAddress(deviceName: String!, redisChannel: String!): RedisClientResult!
```

## MonsterMQ Core · RedisClientResult

```text
success: Boolean!
client: RedisClient
errors: [String!]!
```

## MonsterMQ Core · RetainedMessage

```text
topic: String!
payload: String!
format: DataFormat!
timestamp: Long!
qos: Int!
messageExpiryInterval: Long
contentType: String
responseTopic: String
payloadFormatIndicator: Boolean
userProperties: [UserProperty!]
```

## MonsterMQ Core · SchemaPolicyValidationResult

```text
policyName: String!
topicFilter: String!
valid: Boolean!
errorCategory: String
errorDetail: String
```

## MonsterMQ Core · Script

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
config: ScriptConfig!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
executionCount: Long
errorCount: Long
lastExecutionTime: String
lastExecutionStatus: String
recentLogs: [String!]!
```

## MonsterMQ Core · ScriptConfig

```text
language: String!
script: String!
triggerType: ScriptTriggerType!
topicFilters: [String!]!
triggerOnChangeOnly: Boolean
timerIntervalMs: Int
instanceMode: ScriptInstanceMode!
timeoutMs: Int
description: String
```

## MonsterMQ Core · ScriptLanguage

```text
name: String!
displayName: String!
description: String
isDefault: Boolean
documentation: String!
skill: String!
```

## MonsterMQ Core · ScriptMutations

```text
create(input: ScriptInput!): ScriptResult!
update(name: String!, input: ScriptInput!): ScriptResult!
delete(name: String!): Boolean!
toggle(name: String!, enabled: Boolean!): ScriptResult!
start(name: String!): ScriptResult!
stop(name: String!): ScriptResult!
test(input: ScriptInput!, testTopic: String, testPayload: String, testArgs: String): ScriptTestResult!
```

## MonsterMQ Core · ScriptPublishedMessage

```text
topic: String!
payload: String!
qos: Int!
retain: Boolean!
```

## MonsterMQ Core · ScriptResult

```text
script: Script
success: Boolean!
errors: [String!]!
```

## MonsterMQ Core · ScriptTestResult

```text
success: Boolean!
returnValue: String
outputMessages: [ScriptPublishedMessage!]!
logs: [String!]!
errors: [String!]!
executionTimeMs: Float!
```

## MonsterMQ Core · Session

```text
clientId: String!
nodeId: String!
metrics: [SessionMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [SessionMetrics!]!
subscriptions: [MqttSubscription!]!
cleanSession: Boolean!
sessionExpiryInterval: Long!
clientAddress: String
connected: Boolean!
queuedMessageCount: Long!
information: String
protocolVersion: Int
receiveMaximum: Int
maximumPacketSize: Long
topicAliasMaximum: Int
```

## MonsterMQ Core · SessionMetrics

```text
messagesIn: Float!
messagesOut: Float!
connected: Boolean
lastPing: String
inFlightMessagesRcv: Int
inFlightMessagesSnd: Int
timestamp: String!
```

## MonsterMQ Core · SessionMutations

```text
removeSessions(clientIds: [String!]!): SessionRemovalResult!
```

## MonsterMQ Core · SessionRemovalDetail

```text
clientId: String!
success: Boolean!
error: String
nodeId: String
```

## MonsterMQ Core · SessionRemovalResult

```text
success: Boolean!
message: String
removedCount: Int!
results: [SessionRemovalDetail!]!
```

## MonsterMQ Core · SparkplugBDecoder

```text
name: String!
namespace: String!
nodeId: String!
config: SparkplugBDecoderConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: SparkplugBDecoderMetrics!
```

## MonsterMQ Core · SparkplugBDecoderConfig

```text
sourceNamespace: String!
subscriptions: [SparkplugBSubscription!]!
rules: [SparkplugBDecoderRule!]!
```

## MonsterMQ Core · SparkplugBDecoderMetrics

```text
messagesIn: Float!
messagesOut: Float!
messagesSkipped: Float!
timestamp: String!
```

## MonsterMQ Core · SparkplugBDecoderMutations

```text
create(input: SparkplugBDecoderInput!): SparkplugBDecoderResponse!
update(name: String!, input: SparkplugBDecoderInput!): SparkplugBDecoderResponse!
delete(name: String!): SparkplugBDecoderResponse!
toggle(name: String!, enabled: Boolean!): SparkplugBDecoderResponse!
reassign(name: String!, nodeId: String!): SparkplugBDecoderResponse!
addRule(deviceName: String!, rule: SparkplugBDecoderRuleInput!): SparkplugBDecoderResponse!
deleteRule(deviceName: String!, ruleName: String!): SparkplugBDecoderResponse!
```

## MonsterMQ Core · SparkplugBDecoderResponse

```text
success: Boolean!
errors: [String!]
decoder: SparkplugBDecoder
```

## MonsterMQ Core · SparkplugBDecoderRule

```text
name: String!
nodeIdRegex: String!
deviceIdRegex: String!
destinationTopic: String!
transformations: JSON
```

## MonsterMQ Core · SparkplugBSubscription

```text
nodeId: String!
deviceIds: [String!]!
```

## MonsterMQ Core · SystemLogEntry

```text
timestamp: String!
level: String!
logger: String!
message: String!
thread: Long!
node: String!
sourceClass: String
sourceMethod: String
parameters: [String!]
exception: ExceptionInfo
```

## MonsterMQ Core · TelegramClient

```text
name: String!
namespace: String!
nodeId: String!
config: TelegramClientConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [TelegramClientMetrics!]!
```

## MonsterMQ Core · TelegramClientConfig

```text
botToken: String!
pollingTimeoutSeconds: Int!
reconnectDelayMs: Long!
proxyHost: String
proxyPort: Int
parseMode: String!
allowedUsers: [String!]!
```

## MonsterMQ Core · TelegramClientMetrics

```text
messagesIn: Float!
messagesOut: Float!
errors: Float!
registeredChats: Int!
timestamp: String!
```

## MonsterMQ Core · TelegramClientMutations

```text
create(input: TelegramClientInput!): TelegramClientResult!
update(name: String!, input: TelegramClientInput!): TelegramClientResult!
delete(name: String!): Boolean!
start(name: String!): TelegramClientResult!
stop(name: String!): TelegramClientResult!
toggle(name: String!, enabled: Boolean!): TelegramClientResult!
reassign(name: String!, nodeId: String!): TelegramClientResult!
```

## MonsterMQ Core · TelegramClientResult

```text
success: Boolean!
client: TelegramClient
errors: [String!]!
```

## MonsterMQ Core · TimeBaseLogger

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
config: TimeBaseLoggerConfig!
metrics: TimeBaseLoggerMetrics
isLocal: Boolean!
```

## MonsterMQ Core · TimeBaseLoggerConfig

```text
endpointUrl: String!
authType: String!
username: String
topicFilters: [String!]!
tableName: String
tableNameJsonPath: String
topicNameColumn: String
payloadFormat: String!
jsonSchema: JSON!
queueType: String!
queueSize: Int!
diskPath: String!
bulkSize: Int!
bulkTimeoutMs: Long!
reconnectDelayMs: Long!
headers: JSON!
```

## MonsterMQ Core · TimeBaseLoggerMetrics

```text
messagesIn: Float
messagesValidated: Float
messagesWritten: Float
messagesSkipped: Float
validationErrors: Float
writeErrors: Float
queueSize: Int
queueCapacity: Int
queueFull: Boolean
connected: Boolean
```

## MonsterMQ Core · TimeBaseLoggerMutationResponse

```text
success: Boolean!
logger: TimeBaseLogger
errors: [String!]!
```

## MonsterMQ Core · TimeBaseLoggerMutations

```text
create(input: TimeBaseLoggerInput!): TimeBaseLoggerMutationResponse!
update(name: String!, input: TimeBaseLoggerInput!): TimeBaseLoggerMutationResponse!
delete(name: String!): Boolean!
toggle(name: String!, enabled: Boolean!): Boolean!
reassign(name: String!, nodeId: String!): Boolean!
```

## MonsterMQ Core · Topic

```text
name: String!
value(format: DataFormat = JSON): TopicValue
```

## MonsterMQ Core · TopicAnalysisResponse

```text
response: String!
topicsAnalyzed: Int!
model: String
error: String
```

## MonsterMQ Core · TopicNamespace

```text
name: String!
topicFilter: String!
schemaPolicyName: String!
enabled: Boolean!
enforcementMode: String!
description: String
tags: [String!]
createdAt: String!
updatedAt: String!
```

## MonsterMQ Core · TopicNamespaceMutations

```text
create(input: TopicNamespaceInput!): TopicNamespaceResult!
update(name: String!, input: TopicNamespaceInput!): TopicNamespaceResult!
delete(name: String!): Boolean!
toggle(name: String!, enabled: Boolean!): TopicNamespaceResult!
```

## MonsterMQ Core · TopicNamespaceResult

```text
success: Boolean!
namespace: TopicNamespace
errors: [String!]!
```

## MonsterMQ Core · TopicSchemaPolicy

```text
name: String!
jsonSchema: JSON!
payloadType: String!
contentType: String
version: String
description: String
examples: [String!]
createdAt: String!
updatedAt: String!
```

## MonsterMQ Core · TopicSchemaPolicyMutations

```text
create(input: TopicSchemaPolicyInput!): TopicSchemaPolicyResult!
update(name: String!, input: TopicSchemaPolicyInput!): TopicSchemaPolicyResult!
delete(name: String!): Boolean!
```

## MonsterMQ Core · TopicSchemaPolicyResult

```text
success: Boolean!
policy: TopicSchemaPolicy
errors: [String!]!
```

## MonsterMQ Core · TopicUpdate

```text
topic: String!
payload: String!
format: DataFormat!
timestamp: Long!
qos: Int!
retained: Boolean!
clientId: String
```

## MonsterMQ Core · TopicUpdateBulk

```text
updates: [TopicUpdate!]!
count: Int!
timestamp: Long!
```

## MonsterMQ Core · TopicValue

```text
topic: String!
payload: String!
format: DataFormat!
timestamp: Long!
qos: Int!
messageExpiryInterval: Long
contentType: String
responseTopic: String
payloadFormatIndicator: Boolean
userProperties: [UserProperty!]
```

## MonsterMQ Core · UserInfo

```text
username: String!
enabled: Boolean!
canSubscribe: Boolean!
canPublish: Boolean!
isAdmin: Boolean!
createdAt: String
updatedAt: String
aclRules: [AclRuleInfo!]!
```

## MonsterMQ Core · UserManagementMutations

```text
createUser(input: CreateUserInput!): UserManagementResult!
updateUser(input: UpdateUserInput!): UserManagementResult!
deleteUser(username: String!): UserManagementResult!
setPassword(input: SetPasswordInput!): UserManagementResult!
createAclRule(input: CreateAclRuleInput!): UserManagementResult!
updateAclRule(input: UpdateAclRuleInput!): UserManagementResult!
deleteAclRule(id: String!): UserManagementResult!
```

## MonsterMQ Core · UserManagementResult

```text
success: Boolean!
message: String
user: UserInfo
aclRule: AclRuleInfo
```

## MonsterMQ Core · UserProperty

```text
key: String!
value: String!
```

## MonsterMQ Core · VirtualTopicBinding

```text
kind: VirtualTopicBindingKind!
target: String!
access: VirtualTopicAccess!
```

## MonsterMQ Core · VirtualTopicIssue

```text
code: String!
nodeId: ID
path: String
message: String!
```

## MonsterMQ Core · VirtualTopicNode

```text
id: ID!
parentId: ID
segment: String!
description: String
binding: VirtualTopicBinding
```

## MonsterMQ Core · VirtualTopicPreviewResult

```text
routes: [VirtualTopicRoute!]!
errors: [VirtualTopicIssue!]!
```

## MonsterMQ Core · VirtualTopicRoute

```text
nodeId: ID!
virtualPath: String!
canonicalPath: String!
access: VirtualTopicAccess!
```

## MonsterMQ Core · VirtualTopicTree

```text
schemaVersion: Int!
id: ID!
name: String!
rootPath: String!
description: String
enabled: Boolean!
revision: String!
nodes: [VirtualTopicNode!]!
```

## MonsterMQ Core · VirtualTopicTreeMutationResult

```text
success: Boolean!
tree: VirtualTopicTree
appliedRevision: String
errors: [VirtualTopicIssue!]!
```

## MonsterMQ Core · VirtualTopicValidationResult

```text
valid: Boolean!
errors: [VirtualTopicIssue!]!
warnings: [VirtualTopicIssue!]!
```

## MonsterMQ Core · WinCCOaAddress

```text
query: String!
topic: String!
description: String!
answer: Boolean!
retained: Boolean!
```

## MonsterMQ Core · WinCCOaClient

```text
name: String!
namespace: String!
nodeId: String!
config: WinCCOaConnectionConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [WinCCOaClientMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [WinCCOaClientMetrics!]!
```

## MonsterMQ Core · WinCCOaClientMetrics

```text
messagesIn: Float!
connected: Boolean!
timestamp: String!
```

## MonsterMQ Core · WinCCOaClientResult

```text
success: Boolean!
client: WinCCOaClient
errors: [String!]!
```

## MonsterMQ Core · WinCCOaConnectionConfig

```text
graphqlEndpoint: String!
websocketEndpoint: String
username: String
token: String
reconnectDelay: Long!
connectionTimeout: Long!
messageFormat: WinCCOaMessageFormat!
transformConfig: WinCCOaTransformConfig!
addresses: [WinCCOaAddress!]!
```

## MonsterMQ Core · WinCCOaDeviceMutations

```text
create(input: WinCCOaClientInput!): WinCCOaClientResult!
update(name: String!, input: WinCCOaClientInput!): WinCCOaClientResult!
delete(name: String!): Boolean!
start(name: String!): WinCCOaClientResult!
stop(name: String!): WinCCOaClientResult!
toggle(name: String!, enabled: Boolean!): WinCCOaClientResult!
reassign(name: String!, nodeId: String!): WinCCOaClientResult!
addAddress(deviceName: String!, input: WinCCOaAddressInput!): WinCCOaClientResult!
updateAddress(deviceName: String!, query: String!, input: WinCCOaAddressInput!): WinCCOaClientResult!
deleteAddress(deviceName: String!, query: String!): WinCCOaClientResult!
```

## MonsterMQ Core · WinCCOaTransformConfig

```text
removeSystemName: Boolean!
convertDotToSlash: Boolean!
convertUnderscoreToSlash: Boolean!
regexPattern: String
regexReplacement: String
```

## MonsterMQ Core · WinCCUaAddress

```text
type: WinCCUaAddressType!
topic: String!
description: String
retained: Boolean!
nameFilters: [String!]
includeQuality: Boolean
systemNames: [String!]
filterString: String
pipeTagMode: String
tagName: String
jsonPath: String
timestampJsonPath: String
timestampFormat: String
```

## MonsterMQ Core · WinCCUaClient

```text
name: String!
namespace: String!
nodeId: String!
config: WinCCUaConnectionConfig!
enabled: Boolean!
createdAt: String!
updatedAt: String!
isOnCurrentNode: Boolean!
metrics: [WinCCUaClientMetrics!]!
metricsHistory(from: String, to: String, lastMinutes: Int): [WinCCUaClientMetrics!]!
```

## MonsterMQ Core · WinCCUaClientMetrics

```text
messagesIn: Float!
connected: Boolean!
timestamp: String!
```

## MonsterMQ Core · WinCCUaClientResult

```text
success: Boolean!
client: WinCCUaClient
errors: [String!]!
```

## MonsterMQ Core · WinCCUaConnectionConfig

```text
dataAccessMode: WinCCUaDataAccessMode!
graphqlEndpoint: String
websocketEndpoint: String
trustAllCertificates: Boolean!
username: String
password: String
pipePath: String
reconnectDelay: Long!
connectionTimeout: Long!
messageFormat: WinCCUaMessageFormat!
transformConfig: WinCCUaTransformConfig!
addresses: [WinCCUaAddress!]!
```

## MonsterMQ Core · WinCCUaDeviceMutations

```text
create(input: WinCCUaClientInput!): WinCCUaClientResult!
update(name: String!, input: WinCCUaClientInput!): WinCCUaClientResult!
delete(name: String!): Boolean!
start(name: String!): WinCCUaClientResult!
stop(name: String!): WinCCUaClientResult!
toggle(name: String!, enabled: Boolean!): WinCCUaClientResult!
reassign(name: String!, nodeId: String!): WinCCUaClientResult!
addAddress(deviceName: String!, input: WinCCUaAddressInput!): WinCCUaClientResult!
updateAddress(deviceName: String!, topic: String!, input: WinCCUaAddressInput!): WinCCUaClientResult!
deleteAddress(deviceName: String!, topic: String!): WinCCUaClientResult!
```

## MonsterMQ Core · WinCCUaTransformConfig

```text
convertDotToSlash: Boolean!
convertUnderscoreToSlash: Boolean!
regexPattern: String
regexReplacement: String
```

## Related guides

- [Applications and automation](applications.md)
- [GraphQL operations and custom scalars](graphql.md)
- [GraphQL input objects](graphql-inputs.md)
- [GraphQL enumerations](graphql-enums.md)
