# Zenoh federation

MonsterMQ can federate live MQTT publications between independent brokers through
[Eclipse Zenoh](https://zenoh.io/). Clients, sessions, subscriptions, queues, and ACLs remain
local to each broker; publications received by one broker are made visible to subscribers on
the others.

## Peer discovery topology

On the same LAN, configure every MonsterMQ broker as a Zenoh peer. The brokers discover one
another using multicast and do not require a central router. Each broker must use a unique
`NodeName` and the same `RemotePrefix`.

```yaml
NodeName: broker-a

Features:
  Zenoh: true

Zenoh:
  Enabled: true
  Mode: peer
  RemotePrefix: monstermq/mqtt
  Allow: ["#"]
  Deny: ["$SYS/#"]
  Deduplication:
    CacheSize: 100000
    TtlSeconds: 300
```

Broker B uses the same configuration with `NodeName: broker-b`. Peer discovery normally requires
both machines to share a multicast-capable network; UDP multicast must not be blocked by the host
firewall, VLAN, or container network.

`Zenoh.Enabled` has no effect if `Features.Zenoh` is `false`. Both are needed; the feature is on by default.

A starting configuration is available at [`config-zenoh.yaml`](../broker/configs/config-zenoh.yaml).

MQTT topic `factory/line1/temperature` maps to Zenoh key
`monstermq/mqtt/factory/line1/temperature`. The Zenoh payload is the unmodified MQTT payload,
so native Zenoh applications can publish and subscribe directly. MonsterMQ metadata is carried
in a versioned Zenoh attachment.

## Topics and Zenoh keys

`RemotePrefix` and `LocalPrefix` are written without leading or trailing slashes and match complete
levels only: `LocalPrefix: data/zen` covers `data/zen` and `data/zen/x`, but not `data/zenoh`.
The topic that equals `LocalPrefix` maps to the key that equals `RemotePrefix`.

An `Allow` filter is limited to the topics below `LocalPrefix`. With `LocalPrefix: data/zenoh`, the
filters `data/#` and `+/zenoh/#` both cover everything below the prefix. The broker logs a warning at
startup for a filter that matches nothing there. Messages are delivered once, even if several `Allow`
filters match.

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

### Messages from native applications

- A put becomes a QoS 0 message without the retain flag.
- A delete becomes an empty message with the retain flag. As in MQTT, this clears the retained message and
  the last value of the topic, and subscribers receive the empty message.
- Puts and deletes whose key contains wildcards (`a/*`, `a/**`), or whose topic would contain `+` or `#`, are
  rejected. To clear several topics, send one delete for each of them.

Warnings about rejected samples and failed publications are limited to one every ten seconds for each kind.

## Semantics and limits

- Federation forwards live publications with deduplication; it does not durably queue or replay missed publications after an outage.
- Retained updates and retained deletions are replicated while brokers are connected.
- `$SYS/#` is local by default. `Deny` takes precedence over `Allow`.
- Kafka `Bus.Enabled` and `Zenoh.Enabled` are mutually exclusive.
- Access control is configured in the Zenoh router or network.
- This feature does not provide shared sessions, global shared subscriptions, or client failover.

For routed networks, NAT boundaries, or networks where multicast is unavailable, use explicit
router-backed client mode:

```yaml
Zenoh:
  Enabled: true
  Mode: client
  Connect:
    - tcp/zenoh-router-1.example:7447
    - tcp/zenoh-router-2.example:7447
```

### User and password

```yaml
Zenoh:
  User: broker-a
  Password: change-me
```

The router or peer on the other side must know the user. The password is sent in a challenge, but the
messages are only encrypted with TLS.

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

### NodeName

Every broker needs its own `NodeName`. It identifies the broker in query replies and log messages. If two
brokers use the same name, for example after copying a configuration, they still exchange messages, and both
log a warning. A wildcard query then returns only one of their two replies.

### Connection

The broker starts even if it cannot open the Zenoh session, for example because the router is not running
yet. It tries again in the background, after one second and then with increasing delays of up to one minute.
Set `RequireConnection: true` to stop the broker instead if the first attempt fails. An invalid
configuration always stops it. In peer mode a session opens without other nodes, so there is nothing to
wait for.

An open session reconnects by itself after an interruption. The broker logs when it has lost the connection
to all other nodes and when it is back. Messages published in the meantime are not sent later.

### Congestion

Messages are sent in the background, in the order in which the broker received them. A slow network does not
delay the MQTT clients, but it can lose messages:

```yaml
Zenoh:
  Publish:
    CongestionControl: QOS
    MaxQueued: 100000
    MaxQueuedMb: 64
```

- `QOS` uses `DROP` for QoS 0 and `BLOCK` for QoS 1 and 2. With `DROP`, Zenoh discards a message if a link is
  congested, and nobody is told. With `BLOCK`, the sender waits up to 5 seconds for each message. `DROP` and
  `BLOCK` apply to all messages.
- While the sender waits, up to `MaxQueued` messages or `MaxQueuedMb` megabytes are kept. Further ones are
  dropped, and the log shows their number. QoS 0 messages use at most half of this space.

QoS 1 and 2 publishers get their acknowledgement from the local broker and not from the others. Zenoh does
not confirm the delivery, so the federation does not guarantee it for any QoS.

### Metrics

`messageBusOut` counts the messages that were handed to Zenoh while another node was connected, not the ones
that a filter or a full queue held back. Messages that Zenoh itself discards with `DROP` are included.
`messageBusIn` counts the messages that were received and accepted. Both also contain the traffic of the
other links between brokers, such as PeerLink replicas.

### Brokers that are also linked by PeerLink

Brokers can be linked by both [PeerLink](peerlink.md#zenoh-coexistence) and Zenoh. Each message is still
delivered once on every broker. See there for the limits.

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

The reply key of a JSON document is the query with each wildcard replaced by the `NodeName`, in which
characters other than letters, digits, `.`, `_` and `-` are percent-encoded: `broker-a` answers
`monstermq/mqtt/*/temp` under `monstermq/mqtt/broker-a/temp`. It is not the key of a topic. Because the
keys differ between brokers, callers receive the documents of all brokers with the default consolidation.
If several brokers have a value for a query without wildcards, the default consolidation returns one of
them; use the consolidation mode `NONE` to receive all.

`LocalPrefix` selects/removes an MQTT-side prefix and is empty by default; `RemotePrefix` replaces it on
the Zenoh side and defaults to `monstermq/mqtt`. With `RemotePrefix: ""` the broker uses the root of the
Zenoh network and exchanges data with every other application there.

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

A rejected or failed query, or one that is open while the broker stops, ends with a Zenoh error reply:
`{"brokerId": "broker-a", "error": "Too many queries"}`. Problems that a database store only logs are not
reported; the topics of that store are then missing.
