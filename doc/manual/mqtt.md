# MonsterMQ Core · MQTT delivery and sessions

[Manual](README.md) · Core 1.8.37

## Topics, filters and live delivery

Publish to an exact, case-sensitive name such as `plant/line1/oven7/temperature`. Leading, trailing and doubled slashes change the name. Use `+` for one whole level and `#` at the end for zero or more levels. For example, `plant/+/+/temperature` selects the temperature stream across lines. `plant/line1/#` selects every measurement on line 1. Wildcards are invalid in publish names, including REST and GraphQL writes. A root wildcard does not cover topics beginning with `$`. Subscribe explicitly to `$SYS/#` when permitted.

Choose QoS 0 for samples that can be replaced, QoS 1 when a recipient can handle duplicates and QoS 2 when the additional MQTT handshake is justified. The subscription's granted QoS can lower the delivery level. A publisher gets the acknowledgement when the message is stored for all persistent sessions that need it, see [clustering](../clustering.md#acknowledged-messages). Archive writes, remote bridges, workflow side effects and peer delivery have separate failure modes. Put a stable event identifier in commands or records that must be deduplicated.

Use a retained message for the latest public status of an asset. Use a last will for unexpected disconnection, such as a retained `offline` value, and publish a fresh `online` value after reconnecting. Distinguish the client's original retain request from the flag delivered on a live subscription. MQTT 5 subscription options, bridge protocol and retained replay affect that flag.

## Reconnect and offline queue checklist

1. Use a stable, unique client ID. A second connection with the same ID can take over the first session.
2. On MQTT 3.1.1 set Clean Session to false. On MQTT 5 set a nonzero Session Expiry Interval and reconnect with Clean Start false before expiry.
3. Establish a QoS 1 or 2 subscription before disconnecting. Publish numbered QoS 1 messages while the subscriber is offline.
4. Reconnect and inspect Session Present, delivery order, duplicates and gaps. Test a process restart separately. Check both the session store and the queue store.
5. Check message expiry, queue capacity and `QueuedMessagesEnabled`. Retained replay is independent of queued delivery. Use non-retained messages in the queue test.

For MQTT 5 request/reply, subscribe to the response topic before sending the request. Carry a correlation value to distinguish concurrent requests. Check every hop for property support. A 3.1.1 hop cannot carry MQTT 5 properties. Set message expiry shorter than the period after which acting on the message would be unsafe.

## MQTT 5 and delivery limits

See [MQTT 5 on MonsterMQ Core](../mqtt5.md) for packet limits, subscription options and client examples. Core rejects shared subscriptions.

Use `BulkProcessing` to batch matching and routing, and `BulkMessaging` to batch delivery. For latency-sensitive commands test both disabled. For telemetry increase batch sizes gradually and compare throughput, tail latency and heap occupancy. `Queues` controls internal work and database batches. `MqttTcpServer` controls sockets, in-flight work and per-client pending deliveries. Backpressure can pause reads when event loops lag. A growing offline backlog calls for inspection of subscribers and persistence as well as network buffers.

## Rate and capacity controls

`MaxPublishRate` limits incoming MQTT publishes per client per second. `MaxSubscribeRate` concerns messages delivered to the subscriber per second, including fan-out from wildcard subscriptions. Zero means unlimited. An over-limit client can be disconnected. Test bursts and reconnect behavior before selecting a threshold. Apply separate quotas to HTTP endpoints and internal producers.

Estimate pending payload bytes as offline clients × matching messages per second per client × outage seconds × mean payload bytes. For 20 offline clients at 5 messages/s for 60 seconds with 1 KiB payloads, the payload alone is about 5.9 MiB. Allow additional room for topics, indexes, MQTT properties and retries. Size live buffers, offline queues, archive buffers and PeerLink logs separately.

## Related guides

- [Persistence and history](storage.md)
- [Users, ACLs and TLS](security.md)
- [MQTT v5.0](../mqtt5.md)
