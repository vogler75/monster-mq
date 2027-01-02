# Clustering

MonsterMQ uses Vert.x and Hazelcast for a shared event bus, node discovery, and
cluster coordination. Configure all nodes to use the same persistent databases
for sessions, queues, and configuration. Local SQLite databases and `MEMORY`
stores do not become shared simply by enabling clustering.

## Start a Node

From the repository root (relative paths are resolved in `broker/`):

```bash
python make.py run -- -cluster -config config.yaml
```

Give each node a unique, stable name:

```yaml
NodeName: node-a
DefaultStoreType: POSTGRES
RetainedStoreType: HAZELCAST
Postgres:
  Url: jdbc:postgresql://shared-db:5432/monster
  User: system
  Pass: manager
```

In cluster mode `NodeName` is used as the Hazelcast instance name and member
attribute. The fallback is the hostname, or a generated name if hostname lookup
fails. Standalone brokers expose the node ID `local`.

## Discovery and Hazelcast Configuration

`HAZELCAST_MEMBERS` accepts comma-separated TCP/IP member addresses and disables
multicast discovery:

```bash
HAZELCAST_MEMBERS=node-a:5701,node-b:5701 python make.py run -- -cluster
```

`HAZELCAST_CONFIG` loads a Hazelcast **XML** file through `XmlConfigBuilder`:

```bash
HAZELCAST_CONFIG=/etc/monstermq/hazelcast.xml python make.py run -- -cluster
```

If the file is missing the broker logs a warning and falls back to the default
Hazelcast configuration. The broker overrides the cluster name with `MonsterMQ`
and sets the node identity after loading XML. `HAZELCAST_MEMBERS`, when supplied,
overrides the discovery settings afterward. See the repository's
[Docker Hazelcast example](../docker/hazelcast.xml).

## Shared State and Recovery

- The Vert.x event bus routes publications and internal requests across nodes.
- `HAZELCAST` retained and archive last-value stores use the shared Hazelcast
  instance. They are distributed in-memory stores, not disk persistence.
- Persistent MQTT sessions and queued messages use shared database storage.
  Clients must reconnect to a surviving broker; an existing TCP connection is
  not migrated. Client IDs and session-expiry/clean-start settings determine
  whether the stored session is resumed. A client can continue its session on
  another broker without subscribing again.
- With the queue store `POSTGRES`, `MONSTERDB` or `MONGODB`, the broker that receives a QoS 1
  or 2 message queues it for the persistent sessions of all brokers. Messages are
  therefore kept while a client moves and after the broker it was connected to
  has failed. Upgrade all brokers of a cluster: next to an older one, a message
  can be delivered twice.
- A broker acknowledges a QoS 1 or 2 message when it is stored, see
  [Acknowledged messages](#acknowledged-messages).
- When a broker fails, the leader publishes the last wills of the clients that
  were connected to it and ends their clean sessions. If the leader fails, another
  broker takes over. The database keeps topic, payload, QoS, retain flag and delay
  of a will, but not its other MQTT 5 properties. A will that is waiting for its
  delay is lost if the broker that waits fails or stops before. No will is published for a
  client that has already connected to another broker by then. A client that sees
  its will is still online has to publish its status again: a broker that only
  lost its network connection counts as failed too.
- Give each broker its own `NodeName`. The brokers find the sessions of a failed
  broker by this name.
- Device connectors are assigned explicitly through `nodeId`. If their owner
  fails, they remain offline until it returns or an operator reassigns them.
- Use `brokers` and device queries in [GraphQL](graphql.md) to inspect the nodes.

## Acknowledged Messages

A broker sends the PUBACK (QoS 1) or PUBREC (QoS 2) of a message after the message
is committed to the queue store for all persistent sessions that need it. An
acknowledged message is therefore not lost when a broker fails. If no persistent
session needs the message, the broker acknowledges it at once.

- With the queue store `POSTGRES`, `MONSTERDB` or `MONGODB`, this covers the sessions of all
  brokers. With `SQLITE`, every broker queues only for its own clients. The
  acknowledgement then covers only the sessions of the broker that received the
  message. A `MEMORY` queue is lost with its broker.
- QoS 2 messages are passed on when they arrive, not after the PUBREL. After the
  PUBREC, a publisher can continue with any broker.
- A message without an acknowledgement can be stored already. The publisher sends
  it again after a reconnect, so subscribers can get it twice.
- The broker keeps the packet IDs of QoS 2 messages in memory. A publisher with a
  persistent session takes them along to another broker, so its messages are not
  delivered twice. Duplicates are still possible in these cases: a broker was
  stopped, restarted or has failed, the database has failed, the brokers have no
  shared queue store, the previous broker needs more than 2 seconds to answer, or
  the publisher opens connections to two brokers at nearly the same time.
- While the database is not available, the acknowledgements wait and the broker
  repeats the write. Clients whose messages need no queue do not wait. When 1000
  messages or 8 MiB of one connection wait, the broker stops reading from this client.
  It does not answer a PINGREQ of this client then, but it does not close the
  connection either. This concerns mostly MQTT 3.1.1 clients without a limit of their
  own: MQTT 5 clients send only as many messages as `MqttTcpServer.ServerReceiveMaximum` allows.
- A client that reconnects to the same broker meanwhile and sends a waiting message
  again with the DUP flag does not add it a second time. New messages after each
  reconnect, and messages sent again without DUP, do need more memory.
- If `Queues.MessageQueueSize` is set and the queue is full, the broker stops reading
  from clients that wait for an acknowledgement until there is space again. Nothing
  of these clients is lost. Each of them can exceed the limit by a few messages.
  Messages from other sources, for example REST or a device, are lost when the queue
  is full.
- If the database can never accept a message for a session, the broker writes an error
  to the log and leaves it out for this session, so that the other messages do not
  wait forever. Examples are a very long client ID with PostgreSQL, or a message of
  more than about 16 MB with MongoDB or MonsterDB. The publisher still gets the acknowledgement.

Not covered are:

- publishers that do not use MQTT: NATS, REST, GraphQL, the Kafka protocol server and
  devices. They get their answer before the message is in the queue
- messages for clean sessions and QoS 0 subscriptions, which are never stored
- retained messages and archives, which are written separately
- PeerLink, Zenoh and the Kafka bus: other brokers that get the message this way
  are not part of the acknowledgement
- a failure of the database itself, which needs its own redundancy. SQLite can lose
  the last messages when the computer fails, but not when only the broker fails.

A publisher that waits for each acknowledgement before it sends the next message is
slowed down to the speed of the database. Allow several messages in flight, or set
`Queues.AcknowledgeAfterWrite: false`. Then the broker acknowledges at once, and
messages can be lost when it fails.

A write also waits for other work of the same broker in the queue store, mainly for
reading the messages for its online persistent sessions. So the more such sessions get
a message, the slower the publisher becomes. For example, with PostgreSQL on a local
disk, a publisher with one message in flight and 50 online persistent subscribers on its
topic got only about 5 to 12 messages per second through. With one subscriber it was
about 250. If this is too slow, allow more messages in flight, use clean sessions for
subscribers that can miss messages, or switch the setting off.

## Feature Flags and Message Buses

Feature flags are configured per node. Assign devices only to nodes supporting
their feature; device mutations check the target node's advertised feature set.
The broker logs a warning when cluster members have different feature sets.

The optional Kafka message bus uses its configured bus topic. It does not replace
Hazelcast node coordination. [Zenoh federation](zenoh.md) connects independent
brokers and has different session and delivery semantics; Kafka bus and Zenoh
cannot be enabled together.

Implementation: [Monster.kt](../broker/src/main/kotlin/Monster.kt), especially
`clusterSetup`, store creation, and feature publication.
