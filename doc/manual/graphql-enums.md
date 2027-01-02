# MonsterMQ Core · GraphQL enumerations

[Manual](README.md) · Core 1.8.37

See [GraphQL operations](graphql.md) for how to read these signatures and [application examples](applications.md) for executable requests.

## MonsterMQ Core · AggregationFunction

`AVG`, `MIN`, `MAX`, `COUNT`

## MonsterMQ Core · AggregationInterval

`ONE_MINUTE`, `FIVE_MINUTES`, `FIFTEEN_MINUTES`, `ONE_HOUR`, `ONE_DAY`

## MonsterMQ Core · DatabaseConnectionType

`POSTGRES`, `MONGODB`, `SQLITE`, `CRATEDB`, `QUESTDB`, `MONSTERDB`

## MonsterMQ Core · DataFormat

`JSON`, `TEXT`, `BINARY`

## MonsterMQ Core · FlowInputType

`TOPIC`, `TEXT`

## MonsterMQ Core · I3xAuthType

`NONE`, `BASIC`, `BEARER`, `CUSTOM_HEADERS`

## MonsterMQ Core · I3xMessageFormat

`RAW_VALUE`, `JSON_ISO`, `JSON_MS`, `VQT`

## MonsterMQ Core · JDBCLoggerDatabaseType

`QUESTDB`, `POSTGRESQL`, `TIMESCALEDB`, `MYSQL`, `SNOWFLAKE`

## MonsterMQ Core · JDBCLoggerPayloadFormat

`JSON`, `XML`

## MonsterMQ Core · JDBCLoggerQueueType

`MEMORY`, `DISK`

## MonsterMQ Core · KafkaPayloadFormat

`DEFAULT`, `JSON`, `BINARY`, `TEXT`

## MonsterMQ Core · MessageArchiveType

`NONE`, `POSTGRES`, `CRATEDB`, `QUESTDB`, `MONGODB`, `SQLITE`, `MONSTERDB`, `WINCCOA`

## MonsterMQ Core · MessageStoreType

`NONE`, `MEMORY`, `HAZELCAST`, `POSTGRES`, `CRATEDB`, `MONGODB`, `SQLITE`, `MONSTERDB`, `WINCCOA`

## MonsterMQ Core · MqttClientMode

`SUBSCRIBE`, `PUBLISH`

## MonsterMQ Core · NatsAuthType

`ANONYMOUS`, `USERNAME_PASSWORD`, `TOKEN`, `TLS`

## MonsterMQ Core · NatsClientMode

`SUBSCRIBE`, `PUBLISH`

## MonsterMQ Core · OpcUaPublishMode

`SINGLE`, `SEPARATE`

## MonsterMQ Core · OpcUaServerAccessLevel

`READ_ONLY`, `READ_WRITE`

## MonsterMQ Core · OpcUaServerDataType

`BINARY`, `TEXT`, `NUMERIC`, `BOOLEAN`, `JSON`, `UNWRAPPED_JSON`

## MonsterMQ Core · OpcUaServerStatusEnum

`STOPPED`, `STARTING`, `RUNNING`, `ERROR`, `STOPPING`

## MonsterMQ Core · OrderDirection

`ASC`, `DESC`

## MonsterMQ Core · PayloadFormat

`DEFAULT`, `JSON`

## MonsterMQ Core · Plc4xAddressMode

`READ`, `WRITE`, `READ_WRITE`

## MonsterMQ Core · Plc4xProtocol

`AB_ETHERNET`, `ADS`, `BACNET_IP`, `CBUS`, `CANOPEN`, `DELTAV`, `DF1`, `ETHERNET_IP`, `FIRMATA`, `IEC_60870`, `KNXNET_IP`, `MODBUS_TCP`, `MODBUS_RTU`, `MODBUS_ASCII`, `OPEN_PROTOCOL`, `PLC4X`, `S7`, `UMAS`, `PROFINET`

## MonsterMQ Core · Plc4xPublishFormat

`JSON`, `VALUE`

## MonsterMQ Core · RedisClientMode

`SUBSCRIBE`, `PUBLISH`, `KV_SYNC`

## MonsterMQ Core · ScriptInstanceMode

`SINGLETON`, `MULTI_INSTANCE`

## MonsterMQ Core · ScriptTriggerType

`TOPIC`, `TIMER`, `BOTH`, `CALLABLE`

## MonsterMQ Core · SecurityPolicy

`None`, `Basic256Sha256`, `Basic256`, `Basic128Rsa15`, `Aes256_Sha256_RsaPss`, `Aes128_Sha256_RsaOaep`

## MonsterMQ Core · VirtualTopicAccess

`READ_ONLY`, `READ_WRITE`

## MonsterMQ Core · VirtualTopicBindingKind

`EXACT`, `SUBTREE`

## MonsterMQ Core · VirtualTopicOperation

`PUBLISH`, `SUBSCRIBE`, `PROJECT`

## MonsterMQ Core · WinCCOaMessageFormat

`JSON_ISO`, `JSON_MS`, `RAW_VALUE`

## MonsterMQ Core · WinCCUaAddressType

`TAG_VALUES`, `ACTIVE_ALARMS`, `TAG_WRITE`

## MonsterMQ Core · WinCCUaDataAccessMode

`GRAPHQL`, `OPENPIPE`

## MonsterMQ Core · WinCCUaMessageFormat

`JSON_ISO`, `JSON_MS`, `RAW_VALUE`, `RAW_JSON`

## Related guides

- [Applications and automation](applications.md)
- [GraphQL operations and custom scalars](graphql.md)
- [GraphQL input objects](graphql-inputs.md)
- [GraphQL result types and nested operations](graphql-results.md)
