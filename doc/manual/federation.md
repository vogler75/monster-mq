# MonsterMQ Core · Federation and recovery

[Manual](README.md) · Core 1.8.37

## When to use PeerLink

Use PeerLink between Core and Edge, two standalone Core nodes or two Edge nodes when the receiving broker should apply published messages locally. A source retains a bounded log in RAM. Consumers pull batches and commit offsets. The link carries topic, payload, publisher information, QoS, retain, timestamps, remaining expiry and supported MQTT 5 properties. It does not transfer session ownership, users, configuration or entire history tables.

A replica travels one hop. For three brokers needing every publication, connect each pair. A chain stops after the first hop. Never add an MQTT bridge to the same peer pair. Keep one owner for each external input and avoid archiving the same message twice in a shared database.

## Two-way PeerLink with mutual TLS

Merge this fragment into each broker's YAML. Change the top-level `NodeId` to `site-b` on the second host. The entry for the current host is ignored. Use a dedicated peer CA and a unique certificate per host with both client and server usage and URI SAN `urn:monstermq:node:site-a` or `urn:monstermq:node:site-b`. Replace example hostnames and provision the files before enabling.

```yaml
NodeId: site-a
PeerLink:
  Enabled: true
  Listener: {Port: 1890}
  Tls:
    Enabled: true
    CertPath: "certs/peer-{NodeId}.pem"
    KeyPath: "certs/peer-{NodeId}.key"
    TrustStorePath: certs/peer-ca.pem
    ClientAuth: REQUIRED
  Capture:
    Include: ["plant/#"]
    Exclude: ["plant/private/#", "monstermq/hmi/sync/#"]
  Peers:
    - {NodeId: site-a, Address: "site-a.example.org:1890"}
    - {NodeId: site-b, Address: "site-b.example.org:1890"}
```

`Address` means this broker pulls from that peer. `Serve: true` permits that peer to pull from this broker. For one-way A to B, A lists B with `Serve: true` and no address. B lists A with A's address and `Serve: false`. A shared secret bound to TLS or peer certificate pins are alternative authentication arrangements. Keep secret lists private and allow overlap when rotating keys. Check unknown keys, node identity and trust configuration if startup fails.

## PeerLink filters, performance and failure modes

- Narrow `Capture.Include` and `Capture.Exclude` at the source. System topics beginning with `$` stay local. An explicit exclusion list replaces the default HMI exclusion, so preserve it where needed. `Peers[].Receive` further restricts inbound topics.
- `Receive.Bus` affects internal consumers such as subscriptions over the web APIs. `Receive.Archive` controls group ingestion. `Receive.Queue` controls offline queuing. `Receive.BridgeOutbound` defaults to false to reduce loops. `MarkReplicas` can add a source identifier for downstream applications.
- Interest routing can cut traffic when only a few filters match. It must be negotiated on both ends. A default archive filter of `#` can request everything. A new subscription can miss live traffic before its interest reaches the source. Retained updates and clears have separate forwarding behavior.
- Match message size and frame limits on both ends. Estimate log coverage from usable log bytes divided by incoming bytes per second, including metadata. Also check the record count limit. A 256 MiB budget at 4 MiB/s holds at most about 64 seconds before overhead or other limits.
- Inspect `GET /peerlink/v1/status` on the peer listener from loopback with an appropriate TLS client. Check `capacitySeconds`, `lagRecords`, `lostTotal`, `gapLostTotal`, `sourceResets` and `lastError`. Compare both directions. Use `peerLink` in GraphQL for dashboard status.

A network outage can be recovered by offset while the source log still contains the missing records. A consumer crash may replay uncommitted records. A source crash loses unpulled in-memory records. A full log evicts old records. A local MQTT PUBACK cannot guarantee replication. Track event IDs at the application boundary.

A `FILL` snapshot restores missing retained topics. A manual `POST /peerlink/v1/resync?source=site-a` on the receiving broker can replace older local values. Review clocks and conflicting updates before using it. Snapshots do not convey deletion tombstones. Reconcile stale retained data separately and use an archive or application replay for historical gaps.

## Core clustering, Kafka bus and Zenoh

Choose a Hazelcast cluster for shared MQTT state and node discovery. Give each member a stable unique `NodeName`. Use a common PostgreSQL, MonsterDB or MongoDB database for sessions, queues and configuration, and a shared retained store. Local SQLite and memory remain local. `HAZELCAST` retained storage distributes state in memory. Plan separately for a complete cluster shutdown.

Set `HAZELCAST_MEMBERS` to comma-separated TCP discovery addresses, for example `core-a:5701,core-b:5701`. This overrides multicast discovery. `HAZELCAST_CONFIG` selects a Hazelcast XML file. Verify actual membership and advertised addresses in container environments. Run each member with `-cluster` and check `brokers` for the expected nodes. Test reconnect using the same client ID and persistent session. Connectors are assigned to a node. Plan for reassignment if that node fails and prevent two devices from issuing duplicate writes.

`Kafka.Servers` and `Kafka.Bus.Enabled` configure a Kafka message bus with `Kafka.Bus.Topic`. Distinguish this from a Kafka client device and a Kafka protocol listener. Core rejects PeerLink combined with `-cluster` or the Kafka bus. The Kafka bus and Zenoh are mutually exclusive.

Zenoh forwards live publications using prefix mapping and deduplication. Deny filters take precedence. Set `User` and `Password` or TLS endpoints if the router requires them. A current-value query prefers retained values over archive last values and returns only topics that pass the filters. With wildcards, every broker answers with one JSON document. The broker starts without a reachable router and connects later. Plan for missing samples after a network outage and for dropped messages on a congested link.

```yaml
Zenoh:
  Enabled: true
  Mode: client
  Connect: ["tcp/router.example.org:7447"]
  RemotePrefix: monstermq/mqtt
  Allow: ["plant/#"]
  Deny: ["plant/private/#", "$SYS/#"]
```

## Related guides

- [PeerLink YAML settings](yaml-peerlink.md)
- [Clustering](../clustering.md)
- [PeerLink](../peerlink.md)
- [Zenoh federation](../zenoh.md)
