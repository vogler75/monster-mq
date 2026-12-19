# MonsterMQ Core · Redis protocol server

Use a Redis client to read an archive group's last values, write MQTT values or subscribe to live topics over RESP2. The listener accepts inbound clients. To connect Core to an existing Redis deployment, configure a Redis client bridge under `Features.Redis` instead.

## Enable the listener

Merge this fragment into Core's YAML. The example binds the listener to IPv4 loopback. Enable [user management](users.md) and provision the required topic permissions before granting network access.

```yaml
Features:
  RedisServer: true
RedisServer:
  Enabled: true
  Host: "127.0.0.1"
  Port: 6379
  RequireAuth: true
  DefaultDb: 0
  SetRetained: false
  PublishQos: 0
  KeysLimit: 10000
```

Restart the broker after changing the listener configuration. Check the bind address and port in the startup log. An enabled feature alone does not open a socket.

| YAML setting | Core default | Effect |
|---|---|---|
| `Features.RedisServer` | `true` | Allows the server extension to start. Edge defaults this feature to false. |
| `RedisServer.Enabled` | `false` | Requests an inbound listener. |
| `RedisServer.Host` | `0.0.0.0` | Listen address. Use loopback for a local client. |
| `RedisServer.Port` | `6379` | TCP port. Check for an existing Redis service on this port. |
| `RedisServer.RequireAuth` | `true` | Requires login when broker user management is enabled. |
| `RedisServer.DefaultDb` | `0` | Initial archive group selection for each connection. |
| `RedisServer.SetRetained` | `false` | Sets the MQTT retain flag for publications from this listener. |
| `RedisServer.PublishQos` | `0` | MQTT QoS for writes, from 0 to 2. |
| `RedisServer.KeysLimit` | `10000` | Upper bound on key discovery results. |

## Authentication and permissions

Use a named broker account, for example `redis-cli -h 127.0.0.1 -p 6379 --user lab-reader --askpass`. Use an account authorized for the chosen topics. With user management disabled, `RequireAuth` alone cannot enforce login.

Before login, Core permits `AUTH`, `HELLO`, `PING`, `QUIT` and `CLIENT`. A successful PING cannot confirm read or write access. Password-only AUTH tries the user `default` and can fall back to `Admin`. Use explicit usernames for predictable permissions. Reads require subscribe permission and writes require publish permission on the corresponding MQTT topic. See [ACL evaluation](acl.md).

## Map a Redis database to MQTT data

The `Default` archive group maps to DB 0 unless assigned another number. To use a separate group, give its `redisDbNumber` a unique nonnegative value in the dashboard or GraphQL. Check that the group is deployed and has a last-value store. Duplicate mappings prevent the Redis server from starting.

```graphql
query RedisMappings {
  archiveGroups {
    name enabled deployed redisDbNumber topicFilter lastValType lastValReadOnly
  }
}
```

A Redis key is an MQTT topic such as `lab/oven1/temperature`. GET reads the group's current value. Historical samples remain accessible through the [archive API](archiving.md). A retained MQTT value and a group's last value can differ. The database number selects the store, and the MQTT channel keeps its original topic name.

## Read a value and subscribe to changes

For Redis access, assign a free database number such as 3 to the [`LabHistory` archive group](manual/storage.md), enable the Redis server and connect a compatible RESP client. Authenticate with the required credentials. Try these commands in the same Redis session.

```text
SELECT 3
GET lab/oven1/temperature
SUBSCRIBE lab/oven1/temperature
```

After subscribing, publish a new sample from MQTT. If GET works but there are no updates, verify new traffic, channel spelling, subscribe permission and whether the client is in Pub/Sub mode. If SELECT fails, inspect deployed group mappings. Keep a single owner per database number. Check command support before using a Redis client library that expects additional server features.

## Supported commands and limits

| Purpose | Commands |
|---|---|
| Connection | `AUTH`, `HELLO`, `PING`, `ECHO`, `QUIT`, `SELECT`, `CLIENT`, `COMMAND`, `INFO` |
| Values and discovery | `GET`, `GETRANGE`, `SUBSTR`, `MGET`, `SET`, `MSET`, `DEL`, `EXISTS`, `TYPE`, `TTL`, `PTTL`, `KEYS`, `SCAN` |
| Hashes | `HSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HSCAN` |
| Sets and lists | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX` |
| Sorted sets | `ZADD`, `ZRANGE`, `ZREM`, `ZSCORE`, `ZCARD` |
| JSON | `JSON.SET`, `JSON.GET`, `JSON.DEL`, `JSON.TYPE` |
| Pub/Sub | `PUBLISH`, `SUBSCRIBE`, `PSUBSCRIBE`, `UNSUBSCRIBE`, `PUNSUBSCRIBE` |

- `SET` updates the selected last-value store when configured and publishes to MQTT. Use an exact topic inside the group filter. Read-only groups reject store changes.
- `PUBLISH` sends to MQTT and returns integer 0. Check delivery at a subscriber instead of interpreting that return value as the subscriber count.
- Typed values use a JSON envelope with `type` and `value` fields. Check what downstream MQTT clients expect before mixing typed and plain values on a topic.
- `TTL` and `PTTL` return −1 for an existing key and −2 for a missing key. They do not report the archive retention countdown.
- `SCAN` treats COUNT as a hint and returns a zero cursor. Narrow MATCH if the result reaches `KeysLimit`.

For `NOAUTH`, check the account and login command. For `NOPERM`, inspect the account's global permissions and matching topic rules. If SELECT fails, verify the deployed group and database number. If GET is empty, publish a fresh sample and check the topic filter, retained-only setting and last-value store.


See also [broker configuration](manual/yaml-services.md) and [protocol bridges](manual/integrations.md).
