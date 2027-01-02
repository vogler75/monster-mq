# Zenoh federation

MonsterMQ can federate live MQTT publications between independent brokers through
[Eclipse Zenoh](https://zenoh.io/). A message that one broker receives is delivered to the subscribers of all
of them. Clients, sessions, subscriptions, queues and ACLs remain local to each broker. Native Zenoh
applications can take part too: the Zenoh payload is the unmodified MQTT payload, and the metadata of
MonsterMQ travels in an attachment.

- Only live messages are federated. Messages wait for the end of a
  [short interruption](#congestion-and-interruptions), but what is published during a longer outage is not sent
  later.
- Retained messages and their deletion are replicated while the brokers are connected.
- There are no shared sessions, no shared subscriptions across brokers and no client failover. Use a
  [cluster](clustering.md) for these.
- Zenoh and the Kafka message bus (`Kafka.Bus.Enabled`) exclude each other.

## Getting started

### Brokers in one LAN

Configure every broker as a Zenoh peer. The peers discover each other through UDP multicast and need no
router. Firewalls, VLANs and container networks often block multicast.

```yaml
NodeName: broker-a

Zenoh:
  Enabled: true
  Mode: peer
```

The other brokers use the same configuration with their own `NodeName`.
[`config-zenoh.yaml`](../broker/configs/config-zenoh.yaml) is a complete example.

### Brokers in routed networks

Connect the brokers as clients to one or more Zenoh routers:

```yaml
Zenoh:
  Enabled: true
  Mode: client
  Connect:
    - tcp/zenoh-router-1.example:7447
    - tcp/zenoh-router-2.example:7447
```

### Settings

| Setting below `Zenoh` | Default | Meaning |
|---|---|---|
| `Enabled` | `false` | Switches the federation on. It also needs the feature `Features.Zenoh`, which is on by default |
| `Mode` | `peer` | `peer` or `client` |
| `Connect` | `[]` | Endpoints of routers or peers. Required in client mode |
| `User`, `Password` | none | See [User and password](#user-and-password) |
| `Config` | `{}` | See [Native Zenoh settings](#native-zenoh-settings) |
| `RequireConnection` | `false` | See [Start and reconnection](#start-and-reconnection) |
| `RemotePrefix` | `monstermq/mqtt` | See [Prefixes and filters](#prefixes-and-filters) |
| `LocalPrefix` | empty | See [Prefixes and filters](#prefixes-and-filters) |
| `Allow` | `["#"]` | Topic filters that are federated, in both directions |
| `Deny` | `["$SYS/#"]` | Exceptions from `Allow` |
| `Deduplication.CacheSize`, `.TtlSeconds` | `100000`, `300` | How many message ids are remembered, and how long. See [PeerLink](#brokers-that-are-also-linked-by-peerlink) |
| `Publish.*` | | See [Congestion and interruptions](#congestion-and-interruptions) |
| `Queries.*` | | See [Query limits](#query-limits) |

## Topics and Zenoh keys

### Prefixes and filters

A Zenoh key is the MQTT topic with `LocalPrefix` replaced by `RemotePrefix`. By default,
`factory/line1/temperature` becomes `monstermq/mqtt/factory/line1/temperature`. All brokers of a federation
need the same `RemotePrefix`. With `RemotePrefix: ""` the broker uses the root of the Zenoh network and
exchanges data with every other application there.

With a `LocalPrefix`, only the topics below it are federated, and received messages appear below it. Both
prefixes match complete levels: `data/zen` covers `data/zen` and `data/zen/x`, but not `data/zenoh`. Leading
and trailing slashes of the prefixes are ignored. The topic that equals `LocalPrefix` maps to the key that
equals `RemotePrefix`.

`Allow` and `Deny` contain local MQTT topic filters, and `Deny` takes precedence. They apply to sent and
received messages and to queries. An `Allow` filter is limited to the topics below `LocalPrefix`: with
`LocalPrefix: data/zenoh`, the filters `data/#` and `+/zenoh/#` both cover everything below the prefix. The
broker logs a warning at startup for a filter that matches nothing there. Filters may overlap. An invalid
filter, for example an empty one or `a/#/b`, stops the broker. If a message arrives for a
[virtual topic](manual/applications.md#virtual-topics-scripts-and-hmi-projects), the filters apply to the real
topic behind it too.

### Encoding of special topics

MQTT allows topics that are not legal Zenoh keys. The bridge encodes the affected levels in the key and
decodes them on the other side, so every MQTT topic arrives unchanged on another MonsterMQ broker. All
other topics are used as they are.

| In the MQTT topic | In the Zenoh key |
|---|---|
| empty level (`/a`, `a/`, `a//b`) | `%00` |
| `$` | `%24` |
| `*` | `%2A` |
| `?` | `%3F` |
| `@` at the start of a level (Zenoh wildcards do not match such levels) | `%40` |
| characters above U+FFFF, such as emojis (not supported by `zenoh-java`) | UTF-8 bytes, for example `%F0%9F%98%80` |
| `%`, only where it would start one of the sequences above or `%25` | `%25` |

For example, `/lead/x` becomes `%00/lead/x` and `price$/x` becomes `price%24/x`, while `humidity %/x`
stays the same. Native applications must use the encoded form for such topics, also in subscriptions and
queries. Anything else with a `%` in a native key is taken literally. All brokers need a version with
this encoding.

A Zenoh key has at most 65,535 bytes, including the prefix and the encoding. The broker does not send a
message with a longer key and logs a warning.

## Native applications

Applications read and write the keys above. Messages from MonsterMQ carry an attachment with JSON metadata, such
as QoS, client id and the MQTT 5 properties; applications can ignore it. For messages without it:

- A put becomes a QoS 0 message without the retain flag.
- A delete becomes an empty message with the retain flag. As in MQTT, this clears the retained message and
  the last value of the topic, and subscribers receive the empty message.
- Puts and deletes whose key contains wildcards (`a/*`, `a/**`), or whose topic would contain `+` or `#`, are
  rejected. To clear several topics, send one delete for each of them.

Warnings about rejected samples and failed publications are limited to one every ten seconds for each kind.

## Connection

### Start and reconnection

The broker starts even if it cannot open the Zenoh session, for example because the router is not running
yet. It tries again in the background, after one second and then with increasing delays of up to one minute.
Messages published before the session opens are not sent. In peer mode a session opens without other nodes,
so there is nothing to wait for. Set `RequireConnection: true` to stop the broker instead if the first
attempt fails.

An invalid configuration stops the broker. However, Zenoh finds some mistakes only when it opens the session,
for example a missing certificate file or an address in `listen` that it cannot use. Then the broker runs
without Zenoh and repeats the warning `Unable to open the Zenoh session`, unless `RequireConnection` is set.

An open session reconnects by itself after an interruption. The broker logs when it has lost the connection
to all other nodes and when it is back. See [Congestion and interruptions](#congestion-and-interruptions) for
the messages that are published in the meantime.

### User and password

```yaml
Zenoh:
  User: broker-a
  Password: change-me
```

The router or peer that accepts the connection must know the user. The password is sent in a challenge, but
the messages are only encrypted with TLS.

Between two peers, either one can accept the connection. So every broker in peer mode also needs a file with
the users, one `user:password` per line:

```yaml
Zenoh:
  Mode: peer
  User: broker-a
  Password: change-me
  Config:
    transport:
      auth:
        usrpwd:
          dictionary_file: /etc/monstermq/zenoh-users.txt
```

Without this file, a peer with a user and password refuses all connections from other nodes and can only
connect to them itself. The broker logs a warning in this case.

### TLS

Add the parameters to the endpoint, separated by `#` from the address and by `;` from each other:

```yaml
Zenoh:
  Mode: client
  Connect:
    - "tls/router.example.org:7447#root_ca_certificate_file=/etc/monstermq/ca.pem"
```

The host name must match the certificate of the router. Alternatively, set the files for all endpoints in
`Config`, as below.

### Native Zenoh settings

`Config` takes any other setting of the
[Zenoh configuration](https://zenoh.io/docs/manual/configuration/). It is merged over the settings that the
broker derives from `Mode`, `Connect`, `User` and `Password`; lists are replaced. `mode` and
`connect.endpoints` are not allowed there.

```yaml
Zenoh:
  Mode: peer
  Connect: ["tls/broker-b.example.org:7447"]
  Config:
    listen:
      endpoints: ["tls/0.0.0.0:7447"]
    scouting:
      multicast:
        enabled: false
    transport:
      link:
        tls:
          root_ca_certificate: /etc/monstermq/ca.pem
          listen_certificate: /etc/monstermq/broker-a.pem
          listen_private_key: /etc/monstermq/broker-a.key
```

Without `listen`, a peer accepts connections on a random port of all interfaces. The broker does not log
passwords, keys or endpoint parameters.

## Delivery

Each broker delivers a message once, and the messages of one publisher keep their order, except between QoS 0
and the others for a minute after a node was [too slow](#congestion-and-interruptions). Two equal puts of a
native application are two messages.

Received messages go to local subscribers, retained store, archives and queues, but not back to Zenoh. MQTT
ACLs are not checked for them, as the sending broker has already done it. Whoever can write to the Zenoh
network can therefore publish on all allowed topics.

QoS 1 and 2 publishers get their acknowledgement from the local broker and not from the others. Zenoh does
not confirm the delivery, so the federation does not guarantee it for any QoS.

### NodeName

Every broker needs its own `NodeName`. It identifies the broker in query replies and log messages. If two
brokers use the same name, for example after copying a configuration, they still exchange messages, and both
log a warning. A wildcard query then returns only one of their two replies.

### Congestion and interruptions

Messages are sent in the background, in the order in which the broker received them. A slow network does not
delay the MQTT clients, but it can lose messages:

```yaml
Zenoh:
  Publish:
    CongestionControl: QOS
    MaxQueued: 100000
    MaxQueuedMb: 64
```

| `CongestionControl` | If the link to another node is congested |
|---|---|
| `DROP` | Zenoh discards the messages for this node, and nobody is told. |
| `BLOCK` | The sender waits. So a slow node delays the messages for all other nodes. Zenoh closes the link to a node that takes nothing for 5 seconds and then connects again. |
| `QOS` | `DROP` for QoS 0 and `BLOCK` for QoS 1 and 2, as long as the queue has room. If it is full and there can be several nodes, `DROP` applies to all messages until less is published than the slowest node can take, but for at most 10 minutes, so that only slow nodes lose some. The log shows when this starts and ends. |

- **Queue:** while the sender waits, up to `MaxQueued` messages or `MaxQueuedMb` megabytes are kept. Further
  ones are dropped, and the log shows their number. QoS 0 messages use at most half of this space.
- **Slow nodes:** with `QOS`, if messages wait for more than 3 seconds and there can be several nodes, Zenoh
  sends QoS 0 separately for a minute, and again when needed. Then a slow node only loses QoS 0 messages and does
  not delay the others any more, but QoS 0 messages can arrive before or after the QoS 1 and 2 messages of the same
  publisher. The log shows this at most every 10 minutes.
- **Nodes that are even too slow for QoS 1 and 2** delay the messages for all others until the queue is full,
  which can take minutes. In this time, QoS 0 messages that wait for more than 10 seconds are dropped for all
  nodes. If current values are more important than complete ones, set `DROP` or a smaller `MaxQueuedMb`.
- **Interruption:** without a connection to any other node, also after the start, messages wait for up to 30
  seconds, or for up to 10 seconds if `DROP` applies to them. Older ones are dropped, and the log shows their
  number when there is a connection. The waiting ones are sent 2 seconds after the first node is connected, so
  that others that follow a moment later get them too. Messages that were in transit when the connection broke are
  lost. If a node disappears without closing the connection, for example because of an unplugged cable, Zenoh
  needs more than 10 seconds to notice it.
- **Large messages:** if you raise `MaxMessageSizeKb`, note that Zenoh gives a message at most 5 seconds for a
  link, or 15 in client mode, and then closes the link. A message that needs longer does not arrive, and all
  others wait in the meantime. The log shows its topic and size.
- **Stop:** a broker that is stopped sends the waiting messages for up to 2 seconds. The log shows how many it
  had to discard. On a slow link, messages that are still in transit at the end can be lost as well.

If you use a router, connect the brokers in client mode. Then the sender waits for the router for up to 15
seconds instead of 5, and the router first gives up a slow node behind it. Brokers in peer mode can lose
messages for the other nodes in this time.

A router has its own small queue for each node and also waits if it is full. So with `QOS`, a slow node behind a
router can permanently delay the messages for all others by 20 seconds or more, and more than half of the QoS 0
messages can be lost for all nodes. A larger queue in the configuration of the router helps, but is not always
enough. The brokers use this size themselves:

```json5
transport: { link: { tx: { queue: { size: { data: 16 } } } } }
```

If a node behind a router is always too slow, use `DROP`. Then only this node loses messages, but with any QoS.

The operating system buffers megabytes for each connection. A link with less than about 300 KB/s can
therefore look as if it took nothing for 5 seconds. Use a smaller buffer for such links:

```yaml
Zenoh:
  Config:
    transport:
      link:
        tcp:
          so_sndbuf: 65536
```

### Brokers that are also linked by PeerLink

Brokers can be linked by both PeerLink and Zenoh, and each message is still delivered once on every broker.
They recognize the copies by an id in the attachment, which they remember for `Deduplication.TtlSeconds` and
for at most `Deduplication.CacheSize` messages. See the [PeerLink guide](peerlink.md#zenoh-coexistence) for
the details and limits.

PeerLink also recognizes that a client has moved to another broker. With Zenoh alone, the last will that the
first broker publishes late replaces the current status of the client until the client publishes it again.

### Metrics

`messageBusOut` counts the messages that were handed to Zenoh while another node was connected, not the ones
that a filter or a full queue held back. Messages that Zenoh itself discards with `DROP` are included.
`messageBusIn` counts the messages that were received and accepted, and also the replicas of PeerLink.

## Access control

MonsterMQ users and ACLs do not apply to the Zenoh network. Protect it with user and password, TLS and the
access control of the Zenoh routers, and limit the topics with `Allow` and `Deny`.

## Current-value queries

The bridge declares Zenoh queryables for its mapped `Allow` expressions. A Zenoh
query reads matching retained messages first, then deployed archive-group
last-value stores, returning at most one value per MQTT topic. Retained values
win when a topic exists in more than one store. This is a current-value lookup,
not an archive-history query or automatic reconnect synchronization.

The format of a reply depends only on the query:

- A query without wildcards returns the raw payload under the queried key, with the MonsterMQ metadata
  attachment.
- A query with wildcards (`*`, `**`, `$*`) returns one JSON document for each broker that has matching
  topics, also for a single match.

```json
{
  "brokerId": "broker-a",
  "truncated": false,
  "messages": [
    {
      "topic": "factory/line1/temperature",
      "key": "monstermq/mqtt/factory/line1/temperature",
      "payload": "21.5",
      "payloadEncoding": "text",
      "qos": 1,
      "clientId": "sensor-1",
      "messageUuid": "01941f29-7c00-7000-8000-000000000000",
      "timestamp": 1735689600000
    }
  ]
}
```

`topic` is the local MQTT topic of the answering broker and `key` is its Zenoh key. `payloadEncoding` is
`text` for UTF-8 payloads and `base64` for all others. `timestamp` is in epoch milliseconds.

The reply key of a JSON document is the query with the `NodeName` in place of the first wildcard and `_` in
place of each further one: `broker-a` answers `monstermq/mqtt/*/temp/**` under
`monstermq/mqtt/broker-a/temp/_`. Characters of the name other than letters, digits, `.`, `_` and `-` are
percent-encoded. It is not the key of a topic. Because the keys differ between brokers, callers receive the
documents of all brokers with the default consolidation.
If several brokers have a value for a query without wildcards, the default consolidation returns one of
them; use the consolidation mode `NONE` to receive all.

Only topics below `LocalPrefix` that pass `Allow` and `Deny` are returned, and expired messages are left
out. Per-user MQTT ACLs are not applied: anyone who can query the Zenoh network can read all allowed topics.
Use the access control of the Zenoh network to restrict queries further.

All Zenoh wildcards are supported, including `**` at any position and `$*` inside a level. Queries broader
than `RemotePrefix`, such as `**`, return the matching topics of the broker. A query without a match ends
at once without a reply.

### Query limits

Queries are answered in the background and do not delay live messages. Their load is limited:

```yaml
Zenoh:
  Queries:
    MaxConcurrent: 4
    MaxQueued: 100
    MaxResults: 10000
```

- `MaxConcurrent` queries read the stores at the same time, and `MaxQueued` more can wait. The broker
  rejects further ones with an error.
- A JSON document contains at most `MaxResults` topics. If there are more, `truncated` is `true` and the
  selection is arbitrary. Use narrower queries to get all topics. The limit counts topics, not bytes, so
  lower it if topics have large payloads.
- A query with wildcards has at most 2,000 characters and four `**`. Together with `**`, a level can contain
  only one `$*` and another one at its end. The broker rejects other queries with an error.

A rejected or failed query, or one that is open while the broker stops, ends with a Zenoh error reply:
`{"brokerId": "broker-a", "error": "Too many queries"}`. Problems that a database store only logs are not
reported; the topics of that store are then missing.

## Updating from earlier versions

All brokers of a federation need the same version. Earlier ones encode special topics differently, and they
do not see two brokers with the same `NodeName`.

- `RemotePrefix` was empty by default and is now `monstermq/mqtt`. Set `RemotePrefix: ""` to stay at the root.
- Replies to wildcard queries are one JSON document per broker instead of an array, also for a single match.
- `Deny` also applies to queries.
- An invalid filter in `Allow` or `Deny` stops the broker instead of being ignored.
- The broker starts even if Zenoh is not reachable. `RequireConnection: true` restores the strict behaviour.
- `Features.Zenoh: false` now disables Zenoh.
