# MonsterMQ Core · PeerLink YAML settings

[Manual](README.md) · Core 1.8.37

Paths use dots for nesting and `[]` for an item in a YAML sequence. Use nested mappings in the file. An em dash means unset, optional, conditional or no fixed value documented. Defaults are for omitted settings in this snapshot. Treat schema-only entries as compatibility notes. Verify effective behavior on the installed build. Keep credentials and key files private.

Core feature flags default on except VirtualTopicTrees. Some services also require a separate Enabled setting or a saved device. Treat Features.Hmi and HMI.Enabled as alternatives when turning HMI on. To disable HMI or Redfish, set both the feature and the service flag to false. Configure MCP.Enabled explicitly. Omit inherited store overrides. Keep the case of enum values.

The ArchiveGroups and KafkaServer sections document record fields from the configuration schema. In normal database-backed operation use the dashboard, GraphQL or supported import options to manage stored records. A YAML entry alone does not establish a deployed group or device.

## MonsterMQ Core configuration · PeerLink

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Enabled` | boolean | `false` | Start authenticated peer forwarding. |
| `PeerLink.AllowUnauthenticatedPeers` | boolean | `false` | Admit peers without certificate or secret. Accepted only with a non-empty Listener.AllowedNetworks and UserManagement disabled. Logs a WARN on every start. |
| `PeerLink.SharedSecrets` | array | `[]` | Group secrets (base64, at least 16 bytes), first = current, others still accepted. Require Tls.Enabled. Bound to the TLS session. |
| `PeerLink.KeepAliveSeconds` | integer ≥ 1 | `10` | Peer connection keepalive period in seconds. |

## MonsterMQ Core configuration · PeerLink.Listener

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Listener.Address` | string | `0.0.0.0` | Local peer listener bind address. |
| `PeerLink.Listener.Port` | integer 0–65535 | `1890` | 0 = 1890. |
| `PeerLink.Listener.AllowedNetworks` | array | `[]` | CIDR allow-list checked before TLS, e.g. ["10.10.0.0/24"]. Empty = every address. |
| `PeerLink.Listener.MaxPreAuthPerIp` | integer ≥ 1 | `2` | Unauthenticated connections per remote IP. |
| `PeerLink.Listener.AllowPlaintext` | boolean | `false` | A TLS listener also accepts plaintext sessions (TLS migration only). Needs AllowUnauthenticatedPeers. |

## MonsterMQ Core configuration · PeerLink.Tls

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Tls.Enabled` | boolean | `false` | Listener TLS and the default for dialers. Needs CertPath and KeyPath, or AutoGenerate. |
| `PeerLink.Tls.CertPath` | string | — | PEM certificate (ServerAuth and ClientAuth). With AutoGenerate the default is certs/peer-{NodeId}.pem. |
| `PeerLink.Tls.KeyPath` | string | — | PEM private key. With AutoGenerate the default is certs/peer-{NodeId}.key. |
| `PeerLink.Tls.TrustStorePath` | string | — | PEM CA file or legacy PKCS12 truststore that verifies peer certificates. Empty = no chain verification (pins or secrets only). Prefer a CA dedicated to peers. |
| `PeerLink.Tls.TrustStoreType` | `PEM`, `PKCS12` | `PEM` | Format of the dedicated peer trust store. |
| `PeerLink.Tls.TrustStorePassword` | string | — | Credential for the peer trust store. |
| `PeerLink.Tls.ClientAuth` | `NONE`, `REQUEST`, `REQUIRED` | `NONE` | Client certificates on the listener. REQUEST or REQUIRED need TrustStorePath, or pins on every Serve peer. |
| `PeerLink.Tls.IdentityFallback` | `NONE`, `DNS`, `CN` | `NONE` | Peer identity is the URI SAN urn:monstermq:node:&lt;NodeId&gt;. For PKIs without URI SANs, a certificate without such a SAN may instead match by a DNS SAN (DNS) or the Common Name (CN) equal to the NodeId. |
| `PeerLink.Tls.AutoGenerate` | boolean | `false` | Create a self-signed ECDSA certificate for this NodeId when the files are missing. Its SPKI SHA-256 is logged. |

## MonsterMQ Core configuration · PeerLink.Log

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Log.MaxMessages` | integer ≥ 100 | `2000000` | Maximum records in the source log, also bounded by bytes. |
| `PeerLink.Log.MaxBytes` | integer ≥ 1048576 | `268435456` | At least 1 MiB and 4 x MaxRecordBytes. The oldest records are dropped (and counted) when full. |
| `PeerLink.Log.MaxRecordBytes` | integer ≥ 0 | `derived` | Zero derives the limit from MqttTcpServer.MaxMessageSizeKb plus 64 KiB of metadata. Larger records are skipped. |
| `PeerLink.Log.DrainOnShutdownMs` | integer ≥ 0 | `2000` | On shutdown, wait for connected peers to pull what was captured. 0 = off. 5000 is recommended on WinCC OA hosts. |
| `PeerLink.Log.NeverConnectedWarnSec` | integer ≥ 0 | `300` | WARN when a Serve peer has not connected after this many seconds. It pins the log meanwhile. |

## MonsterMQ Core configuration · PeerLink.Capture

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Capture.Wills` | boolean | `true` | Forward wills, never those of this broker's own shutdown. |
| `PeerLink.Capture.Include` | array | `["#"]` | Source capture filters. Topics starting with $ stay local. |
| `PeerLink.Capture.Exclude` | array or null | `HMI sync subtree` | Wins over Include. Null = [&lt;HMI.SyncBaseTopic&gt;/#]. [] also forwards the HMI sync channel. |
| `PeerLink.Capture.EchoSuppressMs` | integer ≥ 0 | `0` | Do not capture a publish that repeats a replica (same topic, payload and retain flag) applied within this window. 0 = off. |

## MonsterMQ Core configuration · PeerLink.Snapshot

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Snapshot.Mode` | `FILL`, `OFF` | `FILL` | FILL: on first contact and after a source restart, retained messages are copied where the receiver has none. |
| `PeerLink.Snapshot.MaxTopics` | integer ≥ 1 | `1000000` | Maximum retained topics in a snapshot. |

## MonsterMQ Core configuration · PeerLink.Interest

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Interest.Enabled` | boolean | `true` | Negotiate interest routing and forward matching traffic. |
| `PeerLink.Interest.Unknown` | `ALL`, `NONE` | `ALL` | What a capable peer gets before its first interest snapshot: ALL (everything) or NONE. |
| `PeerLink.Interest.FlushMs` | integer ≥ 1 | `5` | Coalescing window for interest deltas. |
| `PeerLink.Interest.MaxScanPerFetch` | integer ≥ 1024 | `65536` | Records a source skips at most per FETCH before it answers with a sparse batch. |
| `PeerLink.Interest.MaxFiltersPerPeer` | integer ≥ 1 | `100000` | More filters from one peer: that peer is served everything (one WARN). |
| `PeerLink.Interest.MaxFilterBytes` | integer 1–32768 | `1024` | Byte limit for one interest filter. |

## MonsterMQ Core configuration · PeerLink.Fetch

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Fetch.MaxRecords` | integer ≥ 1 | `4096` | Record limit per pull batch. |
| `PeerLink.Fetch.MaxBytes` | integer ≥ 1 | `1048576` | Byte target for a pull batch. |
| `PeerLink.Fetch.MaxWaitMs` | integer ≥ 10 | `1000` | Long-poll wait, at least 10. Must be below KeepAliveSeconds*1000. |
| `PeerLink.Fetch.LingerMs` | integer ≥ 0 | `0` | Wait in milliseconds for batch accumulation. |
| `PeerLink.Fetch.Pipeline` | integer 1–2 | `1` | Number of concurrent fetches on a link. |
| `PeerLink.Fetch.CrcOnTls` | boolean | `false` | Batch CRC32C also on TLS links (always on plaintext links). |
| `PeerLink.Fetch.ReconnectMaxMs` | integer ≥ 1 | `30000` | Cap of the exponential reconnect backoff. |

## MonsterMQ Core configuration · PeerLink.Receive

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Receive.Bus` | boolean | `true` | Deliver replicas to the internal bus (scripts, REST SSE, GraphQL subscriptions, Redfish). |
| `PeerLink.Receive.BridgeOutbound` | boolean | `false` | MQTT bridges forward replicas to their remote broker (loop risk). |
| `PeerLink.Receive.Archive` | boolean | `true` | Archive replicas. Set false when both nodes archive into one shared database. |
| `PeerLink.Receive.Queue` | boolean | `true` | Queue replicas for offline persistent sessions (default since interest routing, so a session that moves between nodes keeps receiving). |
| `PeerLink.Receive.SharedSubscriptions` | `SKIP`, `DELIVER` | `SKIP` | Wire configuration shared with Edge. Core rejects shared MQTT subscriptions in this snapshot. |
| `PeerLink.Receive.MarkReplicas` | boolean | `false` | Add the user property mmq-peer-src=&lt;NodeId&gt; to replicas. |
| `PeerLink.Receive.CatchUpRateFactor` | number ≥ 0 | `3` | While behind, apply at most this factor x the source's publish rate. 0 = no pacing, otherwise at least 1.5. |
| `PeerLink.Receive.MaxApplyRate` | integer ≥ 0 | `0` | Absolute cap in messages per second. 0 = off. |
| `PeerLink.Receive.MaxRecordAgeMs` | integer ≥ 0 | `0` | Drop live replicas older than this (retained ones are applied silently). 0 = off. |
| `PeerLink.Receive.MaxFrameBytes` | integer ≥ 1 | `16842752` | Largest frame accepted from a source. At least Fetch.MaxBytes + 64 KiB. |
| `PeerLink.Receive.InjectWorkers` | integer 1–16 | `1` | Reserved: one injector per source applies records in order. Values above 1 log a WARN. |

## MonsterMQ Core configuration · PeerLink.Peers[]

| YAML path | Type or values | Default | Purpose |
|---|---|---|---|
| `PeerLink.Peers[].NodeId` | string | — | Unique identity of a remote broker. |
| `PeerLink.Peers[].Address` | string | — | host:port of the peer's PeerLink listener. Present = this node pulls from it. |
| `PeerLink.Peers[].Serve` | boolean | `true` | The peer may pull from this node. |
| `PeerLink.Peers[].Interest` | `INHERIT`, `OFF` | `INHERIT` | OFF: no interest routing with this peer in either direction (dense link). |
| `PeerLink.Peers[].SharedSecrets` | array | `[]` | Per-peer secrets (base64, at least 16 bytes). Replace the group secrets for this peer. Recommended with more than two nodes. |
| `PeerLink.Peers[].Tls.Enabled` | boolean or null | `inherit` | Dialer TLS towards this peer. Null = PeerLink.Tls.Enabled. |
| `PeerLink.Peers[].Tls.PinnedSha256` | array | `[]` | SHA-256 of the peer's SubjectPublicKeyInfo or certificate (hex). A match replaces chain verification. |
| `PeerLink.Peers[].Tls.CertificateIdentity` | string | — | Accepted certificate identity instead of urn:monstermq:node:&lt;NodeId&gt; (exact URI SAN or DNS SAN). |
| `PeerLink.Peers[].Tls.ServerName` | string | — | TLS SNI only. |
| `PeerLink.Peers[].Tls.RequireClientCert` | boolean | `false` | Require a client certificate from this peer (needs Tls.ClientAuth REQUEST or REQUIRED). |
| `PeerLink.Peers[].Tls.InsecureSkipVerify` | boolean | `false` | Do not verify the peer's certificate. The pull direction then counts as unauthenticated unless a shared secret is used. |
| `PeerLink.Peers[].Receive.Include` | array | `["#"]` | Empty = ["#"]. |
| `PeerLink.Peers[].Receive.Exclude` | array | `[]` | Inbound topic filters excluded for this peer. |

## Related guides

- [YAML for listeners, security and storage](yaml-runtime.md)
- [YAML for services and feature flags](yaml-services.md)
- [PeerLink](../peerlink.md)
