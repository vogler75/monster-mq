# MonsterMQ Core · Monitoring and troubleshooting

[Manual](README.md) · Core 1.8.37

## Metrics, logs and Grafana

`Metrics.CollectionIntervalSeconds` defaults to 10 seconds, with `CollectionInterval` as the legacy fallback. Default retention is 24 hours. `Logging.Memory.Entries` sizes the in-process log buffer. Core exposes recent logs through the dashboard and GraphQL systemLogs query and subscription. The former MQTT syslog publisher has been removed. The memory buffer is lost on restart. Monitor event-loop lag, queue growth, worker pool saturation and garbage collection together. Increase database batch sizes only when the database can absorb the resulting bursts.

```graphql
query Health {
  brokers {
    nodeId version
    metrics { messagesIn messagesOut subscriptionCount queuedMessagesCount nodeSessionCount }
    metricsHistory(lastMinutes: 5) { messagesIn messagesOut messageBusIn messageBusOut }
  }
  systemLogs(lastMinutes: 5, limit: 20) { timestamp node level logger message }
}
```

Enable the separate Prometheus service to expose `/metrics` and a Prometheus-compatible query API. Point Grafana's Prometheus data source at the service base URL. Grant only the access needed for the selected data. Inspect authentication, port bindings and the response from a restricted user.

```yaml
Prometheus:
  Enabled: true
  Port: 3001
  RawQueryLimit: 10000
```

```sh
curl -fsSG http://127.0.0.1:3001/api/v1/query \
  --data-urlencode 'query=topics{group="Default",topic="lab/oven1/temperature"}'
```

For JSON data add a selector such as `field="data.temperature"` for a nested numeric field. Instant queries use current values. For `/api/v1/query_range` select a group with history and a supported range and step. If a plot is empty, check the raw MQTT payload, field type, group, time bounds and retention. A successful `/metrics` scrape only establishes access to broker metrics.

## Troubleshooting by symptom

| Symptom | First checks and recovery |
|---|---|
| Broker starts with unexpected settings | Verify executable version, actual `-config` path, working directory, YAML case, duplicate keys and service overrides. Inspect startup logs for each listener. |
| Connection refused or times out | Check listener enabled state, port, bind address, address family, firewall and published container ports. Use MQTT over WS only on a WS or WSS listener. |
| TLS handshake fails | Verify server name, certificate validity, complete chain, trust file, key permissions and client certificate requirements. Check time synchronization. |
| Connect succeeds but no message arrives | Check granted SUBACK, account flags, ACL priorities, exact topic spelling, retained status and publisher identity. Start a narrow live subscription before publishing. |
| Offline data disappears | Check session expiry, client ID reuse, Clean Start, granted QoS, queue settings, message expiry and the node where the session lives. |
| Current data exists but history is empty | Inspect the chosen group's deployment, history type, filter, retained-only mode, read-only state, database connection and batch timeout. Publish a new sample. |
| REST returns HTML or 404 | Verify `/api/v1`, the web listener and reverse-proxy routing. Encode wildcard characters. An empty exact raw read may mean no value exists. |
| GraphQL field is missing | Check the broker edition and version, schema, exact capitalization and selection set. Check the feature, current user and owning node for runtime failures. |
| Device appears but stays offline | Check the assigned node, feature, enabled state, credentials, DNS, trust, file access and remote protocol. Inspect device metrics and connection errors. |
| Duplicate messages or rapid traffic growth | Inspect overlapping filters, output-to-input scripts, redundant connectors, multiple bridges and replay after recovery. Disable one suspected route at a time. |
| Storage or memory keeps growing | Separate current topic cardinality from history rate, offline queues, log buffers, bridge spools and peer lag. Bound each independently. |
| Slow consumers or rising latency | Compare input/output rates, service time, database health, message sizes and queued counts. Test one batch or buffer setting at a time under a repeatable workload. |

## Deployment and upgrade checklist

1. Record broker build, node identity, enabled services, active configuration path, current device owners and database versions.
2. Store private backups of configuration, database state, credentials, certificates, HMI files and disk buffers. Test restoration away from live equipment.
3. Stage the build with isolated topics and external writes disabled. Verify login, anonymous denial, ACLs, TLS, retained replay, session recovery, archive reads and API responses.
4. Upgrade a controlled node, reconnect clients and compare message rate, queue depth, archive lag, peer status and error logs with baseline.
5. Keep rollback artifacts until restart, purge and reconnect tests pass. Restore a matching database snapshot if returning to a build that cannot read newer state. Redact payloads and credentials in support reports.

## Related guides

- [Installation and first connection](getting-started.md)
- [YAML for listeners, security and storage](yaml-runtime.md)
- [Monitoring and Metrics](../monitoring.md)
- [Grafana Integration](../grafana.md)
- [GraphQL System Logs Subscription](../graphql-system-logs.md)
- [System Logging: Migration from MQTT](../mqtt-logging.md)
