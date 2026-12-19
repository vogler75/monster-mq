# MonsterMQ Core · Applications and automation

[Manual](README.md) · Core 1.8.37

## GraphQL authentication, publishing and subscriptions

POST a JSON object containing `query` and optional `variables` to `/graphql` on the configured web listener. Use `Content-Type: application/json`. With user management enabled, authenticate and pass `Authorization: Bearer <token>` on subsequent calls. Core uses JWTs. Renew an expired token through login. Check the response's `errors` array and the operation result separately. Avoid requesting sensitive connector fields when collecting diagnostics.

```graphql
mutation SignIn($username: String!, $password: String!) {
  login(username: $username, password: $password) { success message token isAdmin }
}
```

```graphql
mutation SendSample {
  publish(input: {
    topic: "lab/oven1/temperature", payload: "23.5",
    format: TEXT, qos: 1, retained: false
  }) { success error topic timestamp }
}
```

For live updates connect a GraphQL WebSocket client to the configured path with authentication. Start the subscription before publishing. Use `topicUpdatesBulk` for batches and choose `timeoutMs` and `maxSize` based on latency needs. Re-read state after a disconnect. For missing events query history if it was enabled at the time.

```graphql
subscription LabTemperatures {
  topicUpdates(topicFilters: ["lab/+/temperature"], format: TEXT) {
    topic payload timestamp qos retained clientId
  }
}
```

## REST publishing, bulk ingestion and server-sent events

Use `/api/v1` on the web listener with `RestApi.Enabled`. The examples below use the [isolated lab instance](getting-started.md). Use an authenticated HTTPS URL on protected deployments. The topic path is an MQTT name, so preserve slashes and encode special characters. Encode `#` as `%23` and `+` as `%2B` for reads. Never put wildcard filters into a publish URL.

```sh
curl -fsS -X POST 'http://127.0.0.1:4000/api/v1/topics/lab/oven1/temperature?qos=1&retain=true' \
  -H 'Content-Type: text/plain' --data-binary '24.0'
curl -fsS -X POST http://127.0.0.1:4000/api/v1/write \
  -H 'Content-Type: application/json' \
  --data '{"messages":[{"topic":"lab/oven1/temperature","value":"24.5","qos":1},{"topic":"lab/oven2/temperature","value":"19.5"}]}'
curl -fsS -X POST 'http://127.0.0.1:4000/api/v1/write/influx?base=lab&format=json' \
  -H 'Content-Type: text/plain' --data-binary 'oven,unit=oven1 temperature=24.5,humidity=42.0'
curl -N 'http://127.0.0.1:4000/api/v1/subscribe?topic=lab/%23'
```

The last command keeps the connection open. Send a new sample from another terminal. Server-sent events provide live delivery. Disable response buffering in the reverse proxy. Reconnect and fill any gaps from history. For bulk writes send either `messages` or compact `records`, each compact row in the order `[topic, value, qos, retain]` with trailing fields optional. Check per-request results before retrying an entire batch.

For Line Protocol, `simple` expands fields into topic leaves while `json` groups fields in a JSON payload. Inspect the emitted topic and time fields before setting up permanent filters. For a binary payload use `--data-binary @file` and an appropriate content type. Download exact current or retained bytes using `?raw` or `?retained&raw`. Use JSON mode for wildcard or history queries.

## Virtual topics, scripts and HMI projects

Enable `Features.VirtualTopicTrees` to create an alternate topic hierarchy. A tree has a root path and nodes with parent IDs and segments. An `EXACT` binding maps one target. `SUBTREE` maps a branch. Start with `READ_ONLY`, call `validateVirtualTopicTree` and inspect `previewVirtualTopicTree` for publish, subscribe and projection routes. Check permissions on the virtual and canonical names. Save with revision awareness and test for ambiguous mappings before allowing `READ_WRITE`.

For a read-only virtual topic, test the routing before saving. Supply the following JSON as variables for the query. A successful preview should resolve `display/oven` to `lab/oven1/temperature`. Check the returned errors if an existing root conflicts or the feature is disabled.

```graphql
query PreviewDisplay($tree: VirtualTopicTreeInput!) {
  validateVirtualTopicTree(input: $tree) {
    valid errors { code path message } warnings { code message }
  }
  previewVirtualTopicTree(input: $tree, topicOrFilter: "display/oven", operation: SUBSCRIBE) {
    routes { virtualPath canonicalPath access }
    errors { code message }
  }
}
```

```json
{
  "tree": {
    "schemaVersion": 1,
    "id": "lab-display",
    "name": "Lab display",
    "rootPath": "display",
    "enabled": true,
    "nodes": [
      {
        "id": "oven",
        "segment": "oven",
        "binding": {"kind": "EXACT", "target": "lab/oven1/temperature", "access": "READ_ONLY"}
      }
    ]
  }
}
```

Enable `Features.PythonScripts` for standalone scripting. Query `scriptLanguages` and `scriptDocumentation` on the target broker. Inspect supported language, trigger type, filters, timer interval, instance mode and timeout. Use `script.test` with representative payloads and inspect output messages, logs, execution time and errors. Start with a narrow filter and keep output topics outside the trigger filter.

The HMI service hosts custom projects separately from the administration dashboard. Configure `HMI.Path`, mount location and synchronization. Check `hmis` and `hmiFiles`. Restrict changes to trusted authors because a project can contain executable browser code. Protect the sync topic and check the path and filesystem permissions after deployment.

## Redfish, GenAI and broker MCP tools

Use Redfish mappings to present selected MQTT measurements through a hardware management interface. Review `redfishMappings` and `redfishLiveSensors`, units and stale data. Set `Redfish.AnonymousEnabled` explicitly and test access to `/redfish/v1`. A separate port and a route mounted on the web listener have different network exposure.

For the assistant configure `GenAI.Enabled`, the provider, model and appropriate provider credentials or endpoint. Check `genAiProviders` for configured providers. Review data sent externally, set limits and verify connectivity with a synthetic question. Keep private keys out of YAML examples and avoid forwarding operational payloads without approval.

**The broker MCP endpoint provides live access to operational data and can publish messages.** A public documentation search service only needs the Markdown files. Keep the two services separate.

Core listens separately on `http://127.0.0.1:3000/mcp` when `MCP.Enabled: true`. Set `MCP.Port` explicitly to change it. Use a bearer token when authentication is required. The handler also admits anonymous requests when the Anonymous account is enabled. In this snapshot individual tool calls do not apply the caller's MQTT topic ACLs. Restrict the entire endpoint to callers trusted for reads and writes. SQL archive queries require a supported backend and the correct database dialect.

Use MCP initialization and `tools/list` to discover the running contract before calling a tool. A typical read after initialization uses the following JSON-RPC body.

```json
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get-topic-value","arguments":{"topics":["lab/oven1/temperature"],"archiveGroup":"Default"}}}
```

| Tool | Purpose and primary arguments |
|---|---|
| `list-archive-groups` | Discover groups before reading values or history. |
| `find-topics-by-name` | Search by `name`, with optional namespace, group and limit. |
| `find-topics-by-description` | Search description text using `description`. |
| `get-topic-value` | Read an array of `topics` with optional `archiveGroup`. |
| `set-topic-value` | Publish `topic` and string `payload`, with optional `qos` and `retained`. This changes live state. |
| `query-message-archive` | Read a `topic` with a bounded time range or `lastSeconds` and an explicit `limit`. |
| `query-message-archive-aggregated` | Supply `topics`, `interval` and a time window. Select supported functions and fields. |
| `query-message-archive-by-sql` | Backend and implementation dependent. Check the limitations above before relying on results. |

## Related guides

- [REST operation reference](rest.md)
- [GraphQL operations and custom scalars](graphql.md)
- [GraphQL API](../graphql.md)
- [REST API](../rest-api.md)
- [Redfish Gateway](../redfish-gateway.md)
- [MCP server](../mcp.md)
- [AI Topic Analysis](../ai-topic-analysis.md)
