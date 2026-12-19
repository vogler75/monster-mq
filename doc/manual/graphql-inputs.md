# MonsterMQ Core · GraphQL input objects

[Manual](README.md) · Core 1.8.37

See [GraphQL operations](graphql.md) for how to read these signatures and [application examples](applications.md) for executable requests.

## MonsterMQ Core · AgentInput

```text
name: String!
org: String
site: String
namespace: String!
nodeId: String!
description: String
version: String
tags: [String!]
skills: [AgentSkillInput!]
inputTopics: [String!]
outputTopics: [String!]
allowedPublishTopics: [String!]
triggerType: String
cronExpression: String
cronIntervalMs: Long
cronPrompt: String
provider: String
providerName: String
model: String
apiKey: String
endpoint: String
serviceVersion: String
systemPrompt: String
maxTokens: Int
temperature: Float
maxToolIterations: Int
memoryWindowSize: Int
stateEnabled: Boolean
enableThinking: Boolean
conversationLogEnabled: Boolean
mcpServers: [String!]
useMonsterMqMcp: Boolean
defaultArchiveGroup: String
contextLastvalTopics: JSON
contextRetainedTopics: [String!]
contextHistoryQueries: [ContextHistoryQueryInput!]
timezone: String
taskTimeoutSeconds: Long
subAgentsAllowAll: Boolean
subAgents: [String!]
visibleAgentTags: [String!]
isolatedAgent: Boolean
persistMemory: Boolean
maxCallDepth: Int
streamingEnabled: Boolean
contextMaxTokens: Int
ragEnabled: Boolean
ragArchiveGroup: String
ragTopics: [String!]
ragLookbackSeconds: Long
ragRefreshSeconds: Long
ragMaxResults: Int
embeddingProvider: String
embeddingModel: String
enabled: Boolean
```

## MonsterMQ Core · AgentSkillInput

```text
name: String!
description: String!
inputSchema: JSON
```

## MonsterMQ Core · CertificateConfigInput

```text
securityDir: String = "security"
applicationName: String = "MonsterMQ@localhost"
applicationUri: String = "urn:MonsterMQ:Client"
organization: String = "MonsterMQ"
organizationalUnit: String = "Client"
localityName: String = "Unknown"
countryCode: String = "XX"
createSelfSigned: Boolean = true
keystorePassword: String = "password"
validateServerCertificate: Boolean = true
autoAcceptServerCertificates: Boolean = false
```

## MonsterMQ Core · ChatMessage

```text
role: String!
content: String!
```

## MonsterMQ Core · ContextHistoryQueryInput

```text
archiveGroup: String!
topics: [String!]!
lastSeconds: Int!
interval: String!
function: String!
fields: [String!]
decimals: Int
```

## MonsterMQ Core · CreateAclRuleInput

```text
username: String!
topicPattern: String!
canSubscribe: Boolean = false
canPublish: Boolean = false
priority: Int = 0
```

## MonsterMQ Core · CreateArchiveGroupInput

```text
name: String!
topicFilter: [String!]!
retainedOnly: Boolean = false
lastValType: MessageStoreType!
archiveType: MessageArchiveType!
databaseConnectionName: String
redisDbNumber: Int
payloadFormat: PayloadFormat = DEFAULT
lastValRetention: String
archiveRetention: String
purgeInterval: String
queueType: String = "NONE"
queueSize: Int = 100000
bulkSize: Int = 4000
bulkTimeoutMs: Long = 250
queueDiskPath: String = "data/queue"
lastValReadOnly: Boolean = false
archiveReadOnly: Boolean = false
```

## MonsterMQ Core · CreateDatabaseConnectionInput

```text
name: String!
type: DatabaseConnectionType!
url: String!
username: String
password: String
database: String
schema: String
```

## MonsterMQ Core · CreateUserInput

```text
username: String!
password: String!
enabled: Boolean = true
canSubscribe: Boolean = true
canPublish: Boolean = true
isAdmin: Boolean = false
```

## MonsterMQ Core · DataCatalogInstanceInput

```text
id: String!
typeId: String!
name: String!
baseTopic: String!
properties: JSON!
```

## MonsterMQ Core · DataCatalogRelationInput

```text
sourceId: String!
targetId: String!
relationType: String!
```

## MonsterMQ Core · DataCatalogTypeInput

```text
id: String!
namespace: String!
name: String!
description: String
structure: JSON!
topicPattern: String
```

## MonsterMQ Core · DeviceInput

```text
name: String!
namespace: String!
nodeId: String!
config: JSON
enabled: Boolean
type: String
createdAt: String
updatedAt: String
```

## MonsterMQ Core · FlowClassInput

```text
name: String!
namespace: String!
version: String
description: String
nodes: [FlowNodeInput!]!
connections: [FlowConnectionInput!]!
```

## MonsterMQ Core · FlowConnectionInput

```text
fromNode: String!
fromOutput: String!
toNode: String!
toInput: String!
```

## MonsterMQ Core · FlowInputMappingInput

```text
nodeInput: String!
type: FlowInputType!
value: String!
```

## MonsterMQ Core · FlowInstanceInput

```text
name: String!
namespace: String!
nodeId: String!
flowClassId: String!
inputMappings: [FlowInputMappingInput!]!
outputMappings: [FlowOutputMappingInput!]!
variables: JSON
enabled: Boolean
```

## MonsterMQ Core · FlowNodeInput

```text
id: String!
type: String!
name: String!
config: JSON!
inputs: [String!]!
outputs: [String!]!
language: String
position: FlowPositionInput
```

## MonsterMQ Core · FlowOutputMappingInput

```text
nodeOutput: String!
topic: String!
```

## MonsterMQ Core · FlowPositionInput

```text
x: Float!
y: Float!
```

## MonsterMQ Core · GenAiProviderInput

```text
type: String!
model: String
apiKey: String
endpoint: String
serviceVersion: String
baseUrl: String
temperature: Float
maxTokens: Int
enabled: Boolean
```

## MonsterMQ Core · HmiConfigInput

```text
urlPath: String
isMain: Boolean
title: String
description: String
entryPoint: String
```

## MonsterMQ Core · HmiInput

```text
name: String!
nodeId: String
enabled: Boolean
config: HmiConfigInput!
```

## MonsterMQ Core · I3xAddressInput

```text
elementId: String!
topic: String!
maxDepth: Int = 1
retained: Boolean = false
qos: Int = 0
messageFormat: I3xMessageFormat = RAW_VALUE
removePath: Boolean = false
description: String = ""
```

## MonsterMQ Core · I3xClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: I3xConnectionConfigInput!
```

## MonsterMQ Core · I3xConnectionConfigInput

```text
url: String!
authType: I3xAuthType = NONE
username: String
password: String
token: String
headers: [I3xHeaderInput!] = []
clientId: String = "monstermq-i3x-client"
reconnectDelay: Long = 5000
connectionTimeout: Long = 10000
addresses: [I3xAddressInput!] = []
```

## MonsterMQ Core · I3xHeaderInput

```text
key: String!
value: String!
```

## MonsterMQ Core · InfluxDBLoggerConfigInput

```text
endpointUrl: String!
authType: String!
username: String
password: String
token: String
org: String
bucket: String
db: String
influxTags: [String!]!
topicFilters: [String!]!
tableName: String
tableNameJsonPath: String
topicNameColumn: String
payloadFormat: String = "JSON"
jsonSchema: JSON!
queueType: String = "MEMORY"
queueSize: Int = 10000
diskPath: String = "./buffer/influxdb"
bulkSize: Int = 1000
bulkTimeoutMs: Long = 5000
reconnectDelayMs: Long = 5000
headers: JSON = "{}"
```

## MonsterMQ Core · InfluxDBLoggerInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
config: InfluxDBLoggerConfigInput!
```

## MonsterMQ Core · JDBCLoggerConfigInput

```text
databaseType: JDBCLoggerDatabaseType!
jdbcUrl: String!
username: String!
password: String
topicFilters: [String!]!
tableName: String
tableNameJsonPath: String
topicNameColumn: String
payloadFormat: JDBCLoggerPayloadFormat = JSON
jsonSchema: JSON!
queueType: JDBCLoggerQueueType = MEMORY
queueSize: Int = 10000
diskPath: String = "./buffer"
bulkSize: Int = 1000
bulkTimeoutMs: Long = 5000
reconnectDelayMs: Long = 5000
autoCreateTable: Boolean = true
dbSpecificConfig: JSON
```

## MonsterMQ Core · JDBCLoggerInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: JDBCLoggerConfigInput!
```

## MonsterMQ Core · KafkaClientConfigInput

```text
bootstrapServers: String = "localhost:9092"
groupId: String = "monstermq-subscriber"
payloadFormat: KafkaPayloadFormat = DEFAULT
extraConsumerConfig: JSON
reconnectDelayMs: Long = 5000
destinationTopicPrefix: String
topicKeyRegex: String
topicKeyReplacement: String
inboundEnabled: Boolean = true
outboundEnabled: Boolean = false
outboundTopicFilters: [String!] = []
outboundKafkaTopic: String
extraProducerConfig: JSON
outboundTopicKeyRegex: String
outboundTopicKeyReplacement: String
```

## MonsterMQ Core · KafkaClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: KafkaClientConfigInput!
```

## MonsterMQ Core · KafkaServerInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
host: String = "0.0.0.0"
port: Int = 9092
advertisedHost: String
advertisedPort: Int
storeType: String
streams: [KafkaStreamMappingInput!]!
```

## MonsterMQ Core · KafkaStreamMappingInput

```text
streamName: String!
topicFilter: String!
retentionHours: Int = 168
storeType: String
allowWrite: Boolean = true
```

## MonsterMQ Core · McpServerInput

```text
name: String!
namespace: String!
nodeId: String
url: String!
transport: String
enabled: Boolean
```

## MonsterMQ Core · MonitoringParametersInput

```text
bufferSize: Int = 100
samplingInterval: Float = 0.0
discardOldest: Boolean = false
monitoredItemsBatchSize: Int = 1000
```

## MonsterMQ Core · MqttClientAddressInput

```text
mode: String!
remoteTopic: String!
localTopic: String!
removePath: Boolean = true
qos: Int = 0
noLocal: Boolean = false
retainHandling: Int = 0
retainAsPublished: Boolean = false
messageExpiryInterval: Long
contentType: String
responseTopicPattern: String
payloadFormatIndicator: Boolean = false
userProperties: [UserPropertyInput!]
```

## MonsterMQ Core · MqttClientConnectionConfigInput

```text
brokerUrl: String!
username: String
password: String
clientId: String = "monstermq-client"
cleanSession: Boolean = true
keepAlive: Int = 60
reconnectDelay: Long = 5000
connectionTimeout: Long = 30000
bufferEnabled: Boolean = false
bufferImplementation: String = "MONSTER"
bufferSize: Int = 5000
persistBuffer: Boolean = false
deleteOldestMessages: Boolean = false
sslVerifyCertificate: Boolean = true
protocolVersion: Int = 4
sessionExpiryInterval: Long
receiveMaximum: Int
maximumPacketSize: Long
topicAliasMaximum: Int
tlsCaCertPath: String
tlsClientCertPath: String
tlsClientKeyPath: String
tlsClientKeyPassword: String
tlsClientKeyFormat: String = "PEM"
tlsAlpnProtocols: [String!]
tlsServerName: String
```

## MonsterMQ Core · MqttClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: MqttClientConnectionConfigInput!
```

## MonsterMQ Core · NatsClientAddressInput

```text
mode: NatsClientMode!
natsSubject: String!
mqttTopic: String!
qos: Int = 0
autoConvert: Boolean = true
removePath: Boolean = true
```

## MonsterMQ Core · NatsClientConfigInput

```text
servers: [String!] = ["nats://localhost:4222"]
authType: NatsAuthType = ANONYMOUS
username: String
password: String
token: String
tlsCaCertPath: String
tlsVerify: Boolean = true
connectTimeoutMs: Long = 5000
reconnectDelayMs: Long = 5000
maxReconnectAttempts: Int = -1
useJetStream: Boolean = false
streamName: String
consumerDurableName: String
addresses: [NatsClientAddressInput!] = []
```

## MonsterMQ Core · NatsClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: NatsClientConfigInput!
```

## MonsterMQ Core · Neo4jClientConfigInput

```text
url: String!
username: String!
password: String!
topicFilters: [String!]!
queueSize: Int = 10000
batchSize: Int = 100
reconnectDelayMs: Long = 5000
maxChangeRateSeconds: Int = 0
```

## MonsterMQ Core · Neo4jClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: Neo4jClientConfigInput!
```

## MonsterMQ Core · OpcUaAddressInput

```text
address: String!
topic: String!
publishMode: OpcUaPublishMode = SEPARATE
removePath: Boolean = true
writable: Boolean = false
publishRaw: Boolean = false
```

## MonsterMQ Core · OpcUaConnectionConfigInput

```text
endpointUrl: String!
updateEndpointUrl: Boolean = true
securityPolicy: SecurityPolicy = None
username: String
password: String
subscriptionSamplingInterval: Float = 0.0
keepAliveFailuresAllowed: Int = 3
reconnectDelay: Long = 5000
connectionTimeout: Long = 10000
requestTimeout: Long = 5000
monitoringParameters: MonitoringParametersInput
certificateConfig: CertificateConfigInput
writeConfig: OpcUaWriteConfigInput
```

## MonsterMQ Core · OpcUaDeviceInput

```text
name: String!
namespace: String!
nodeId: String!
config: OpcUaConnectionConfigInput!
enabled: Boolean = true
```

## MonsterMQ Core · OpcUaServerAddressInput

```text
mqttTopic: String!
displayName: String
browseName: String
description: String
dataType: OpcUaServerDataType = TEXT
accessLevel: OpcUaServerAccessLevel = READ_ONLY
unit: String
```

## MonsterMQ Core · OpcUaServerConfigInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
port: Int = 4840
path: String = "monstermq"
hostname: String
bindAddress: String
namespaceUri: String
updateInterval: Long = 1000
bufferSize: Int = 1000
security: OpcUaServerSecurityInput
```

## MonsterMQ Core · OpcUaServerInput

```text
name: String!
namespace: String
nodeId: String = "*"
enabled: Boolean = true
port: Int = 4840
path: String = "server"
hostname: String
bindAddress: String
namespaceIndex: Int = 1
namespaceUri: String = "urn:MonsterMQ:OpcUaServer"
addresses: [OpcUaServerAddressInput!]!
security: OpcUaServerSecurityInput
bufferSize: Int = 1000
updateInterval: Long = 100
```

## MonsterMQ Core · OpcUaServerSecurityInput

```text
keystorePassword: String
securityPolicies: [String!]
allowAnonymous: Boolean
allowUnencrypted: Boolean
certificateDir: String
createSelfSigned: Boolean
keystorePath: String
certificateAlias: String
requireAuthentication: Boolean
```

## MonsterMQ Core · OpcUaWriteConfigInput

```text
enabled: Boolean = false
requestResponseEnabled: Boolean = false
topicPrefix: String = "write"
requestTopicPrefix: String = "request"
responseTopicPrefix: String = "response"
qos: Int = 1
writeTimeout: Long = 5000
```

## MonsterMQ Core · Plc4xAddressInput

```text
name: String!
address: String!
topic: String
qos: Int = 0
retained: Boolean = false
scalingFactor: Float
offset: Float
deadband: Float
publishOnChange: Boolean = true
mode: Plc4xAddressMode = READ
enabled: Boolean = true
jsonPath: String
publishFormat: Plc4xPublishFormat = JSON
```

## MonsterMQ Core · Plc4xClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: Plc4xConnectionConfigInput!
```

## MonsterMQ Core · Plc4xConnectionConfigInput

```text
protocol: Plc4xProtocol!
connectionString: String!
pollingInterval: Long = 1000
reconnectDelay: Long = 5000
enabled: Boolean = true
addresses: [Plc4xAddressInput!] = []
```

## MonsterMQ Core · PublishInput

```text
topic: String!
payload: String!
format: DataFormat = JSON
qos: Int = 0
retained: Boolean = false
```

## MonsterMQ Core · RedfishMappingConfigInput

```text
topicPrefix: String
topicFilters: [String!]!
chassisId: String
defaultReadingType: String
defaultReadingUnits: String
thresholds: RedfishThresholdsInput
jsonSchema: JSON!
```

## MonsterMQ Core · RedfishThresholdsInput

```text
upperCaution: Float
upperCritical: Float
lowerCaution: Float
lowerCritical: Float
```

## MonsterMQ Core · RedisClientAddressInput

```text
mode: RedisClientMode!
redisChannel: String!
mqttTopic: String!
qos: Int = 0
usePatternSubscribe: Boolean = false
usePatternMatch: Boolean = false
kvPollIntervalMs: Long = 0
publishOnChangeOnly: Boolean = false
removePath: Boolean = true
```

## MonsterMQ Core · RedisClientConfigInput

```text
host: String = "localhost"
port: Int = 6379
password: String
database: Int = 0
useSsl: Boolean = false
sslTrustAll: Boolean = false
connectionString: String
maxPoolSize: Int = 6
reconnectDelayMs: Long = 5000
maxReconnectAttempts: Int = -1
loopPrevention: Boolean = true
addresses: [RedisClientAddressInput!] = []
```

## MonsterMQ Core · RedisClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: RedisClientConfigInput!
```

## MonsterMQ Core · ScriptConfigInput

```text
language: String! = "starlark"
script: String!
triggerType: ScriptTriggerType! = TOPIC
topicFilters: [String!]! = []
triggerOnChangeOnly: Boolean = false
timerIntervalMs: Int = 0
instanceMode: ScriptInstanceMode! = SINGLETON
timeoutMs: Int = 200
description: String
```

## MonsterMQ Core · ScriptInput

```text
name: String!
namespace: String! = "script"
nodeId: String! = "local"
enabled: Boolean = true
config: ScriptConfigInput!
```

## MonsterMQ Core · SetPasswordInput

```text
username: String!
password: String!
```

## MonsterMQ Core · SparkplugBDecoderConfigInput

```text
sourceNamespace: String
subscriptions: [SparkplugBSubscriptionInput!]
rules: [SparkplugBDecoderRuleInput!]!
```

## MonsterMQ Core · SparkplugBDecoderInput

```text
name: String!
namespace: String!
nodeId: String!
config: SparkplugBDecoderConfigInput!
enabled: Boolean
```

## MonsterMQ Core · SparkplugBDecoderRuleInput

```text
name: String!
nodeIdRegex: String!
deviceIdRegex: String!
destinationTopic: String!
transformations: JSON
```

## MonsterMQ Core · SparkplugBSubscriptionInput

```text
nodeId: String!
deviceIds: [String!]
```

## MonsterMQ Core · TelegramClientConfigInput

```text
botToken: String!
pollingTimeoutSeconds: Int = 30
reconnectDelayMs: Long = 5000
proxyHost: String
proxyPort: Int
parseMode: String = "Text"
allowedUsers: [String!] = []
```

## MonsterMQ Core · TelegramClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: TelegramClientConfigInput!
```

## MonsterMQ Core · TimeBaseLoggerConfigInput

```text
endpointUrl: String!
authType: String!
username: String
password: String
token: String
topicFilters: [String!]!
tableName: String
tableNameJsonPath: String
topicNameColumn: String
payloadFormat: String = "JSON"
jsonSchema: JSON!
queueType: String = "MEMORY"
queueSize: Int = 10000
diskPath: String = "./buffer/timebase"
bulkSize: Int = 1000
bulkTimeoutMs: Long = 5000
reconnectDelayMs: Long = 5000
headers: JSON = "{}"
```

## MonsterMQ Core · TimeBaseLoggerInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean!
config: TimeBaseLoggerConfigInput!
```

## MonsterMQ Core · TopicDataInput

```text
topic: String!
value: String
```

## MonsterMQ Core · TopicNamespaceInput

```text
name: String!
topicFilter: String!
schemaPolicyName: String!
enabled: Boolean
enforcementMode: String
description: String
tags: [String!]
```

## MonsterMQ Core · TopicSchemaPolicyInput

```text
name: String!
jsonSchema: JSON!
payloadType: String
contentType: String
version: String
description: String
examples: [String!]
```

## MonsterMQ Core · UpdateAclRuleInput

```text
id: String!
username: String
topicPattern: String
canSubscribe: Boolean
canPublish: Boolean
priority: Int
```

## MonsterMQ Core · UpdateArchiveGroupInput

```text
name: String!
topicFilter: [String!]
retainedOnly: Boolean
lastValType: MessageStoreType
archiveType: MessageArchiveType
databaseConnectionName: String
redisDbNumber: Int
payloadFormat: PayloadFormat
lastValRetention: String
archiveRetention: String
purgeInterval: String
queueType: String
queueSize: Int
bulkSize: Int
bulkTimeoutMs: Long
queueDiskPath: String
lastValReadOnly: Boolean
archiveReadOnly: Boolean
```

## MonsterMQ Core · UpdateDatabaseConnectionInput

```text
name: String!
type: DatabaseConnectionType
url: String
username: String
password: String
database: String
schema: String
```

## MonsterMQ Core · UpdateUserInput

```text
username: String!
enabled: Boolean
canSubscribe: Boolean
canPublish: Boolean
isAdmin: Boolean
```

## MonsterMQ Core · UserPropertyInput

```text
key: String!
value: String!
```

## MonsterMQ Core · VirtualTopicBindingInput

```text
kind: VirtualTopicBindingKind!
target: String!
access: VirtualTopicAccess = READ_ONLY
```

## MonsterMQ Core · VirtualTopicNodeInput

```text
id: ID!
parentId: ID
segment: String!
description: String
binding: VirtualTopicBindingInput
```

## MonsterMQ Core · VirtualTopicTreeInput

```text
schemaVersion: Int!
id: ID!
name: String!
rootPath: String!
description: String
enabled: Boolean = true
nodes: [VirtualTopicNodeInput!]!
```

## MonsterMQ Core · WinCCOaAddressInput

```text
query: String!
topic: String!
description: String
answer: Boolean = false
retained: Boolean = false
```

## MonsterMQ Core · WinCCOaClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: WinCCOaConnectionConfigInput!
```

## MonsterMQ Core · WinCCOaConnectionConfigInput

```text
graphqlEndpoint: String = "http://winccoa:4000/graphql"
websocketEndpoint: String
username: String
password: String
token: String
reconnectDelay: Long = 5000
connectionTimeout: Long = 10000
messageFormat: WinCCOaMessageFormat = JSON_ISO
transformConfig: WinCCOaTransformConfigInput
addresses: [WinCCOaAddressInput!]
```

## MonsterMQ Core · WinCCOaTransformConfigInput

```text
removeSystemName: Boolean = true
convertDotToSlash: Boolean = true
convertUnderscoreToSlash: Boolean = false
regexPattern: String
regexReplacement: String
```

## MonsterMQ Core · WinCCUaAddressInput

```text
type: WinCCUaAddressType!
topic: String!
description: String
retained: Boolean = false
nameFilters: [String!]
includeQuality: Boolean = false
systemNames: [String!]
filterString: String
pipeTagMode: String = "SINGLE"
tagName: String
jsonPath: String
timestampJsonPath: String
timestampFormat: String
```

## MonsterMQ Core · WinCCUaClientInput

```text
name: String!
namespace: String!
nodeId: String!
enabled: Boolean = true
config: WinCCUaConnectionConfigInput!
```

## MonsterMQ Core · WinCCUaConnectionConfigInput

```text
dataAccessMode: WinCCUaDataAccessMode = GRAPHQL
graphqlEndpoint: String
websocketEndpoint: String
trustAllCertificates: Boolean = false
username: String
password: String
pipePath: String
reconnectDelay: Long = 5000
connectionTimeout: Long = 10000
messageFormat: String = "JSON_ISO"
transformConfig: WinCCUaTransformConfigInput
```

## MonsterMQ Core · WinCCUaTransformConfigInput

```text
convertDotToSlash: Boolean = true
convertUnderscoreToSlash: Boolean = false
regexPattern: String
regexReplacement: String
```

## Related guides

- [Applications and automation](applications.md)
- [GraphQL operations and custom scalars](graphql.md)
- [GraphQL enumerations](graphql-enums.md)
- [GraphQL result types and nested operations](graphql-results.md)
