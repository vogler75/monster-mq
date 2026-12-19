# MonsterMQ Core · Installation and first connection

[Manual](README.md) · Core 1.8.37

## Core starter configuration and launch commands

Save the following as `core-lab.yaml`. The example uses a writable SQLite **directory**. Core binds network services beyond loopback. Use a private test host or the loopback-only Docker port publications below. Do not expose this profile publicly.

```yaml
TCP: 1883
WS: 0
TCPS: 0
WSS: 0
NATS: 0
DefaultStoreType: SQLITE
SQLite:
  Path: ./db
  EnableWAL: true
GraphQL: {Enabled: true, Port: 4000, Path: /graphql}
Dashboard: {Enabled: true}
RestApi: {Enabled: true}
MCP: {Enabled: false}
Features: {Hmi: false, Redfish: false, Agents: false, GenAi: false}
Redfish: {Enabled: false}
```

For the Core image, run from the directory containing the file. The entrypoint uses `/app/config.yaml` and connects `/app/db` to `/cfg-data/db` when the volume is mounted. Pin a tested release tag when deploying.

```sh
docker run --rm --name core-lab -p 127.0.0.1:1883:1883 -p 127.0.0.1:4000:4000 \
  -v "$PWD/core-lab.yaml:/app/config.yaml:ro" -v core-lab-data:/cfg-data \
  rocworks/monstermq:1.8.37
```

For a source build, install JDK 21, Maven, Python 3.9+ and Node.js with npm. Check out [Core](https://github.com/vogler75/monster-mq) and the [dashboard](https://github.com/vogler75/monster-mq-dashboard) next to each other, making the dashboard available as `dashboard/` in Core via a directory link. Save the profile inside `broker/`. Run the following command from the Core repository root.

```sh
python make.py run -b -nk -- -config core-lab.yaml
```

The wrapper runs the broker in `broker/`. `-b` builds first and `-nk` avoids stopping other instances. Omit `-b` for an existing build. In a distribution, use `./run.sh -config core-lab.yaml` on Linux or macOS and `run.bat -config core-lab.yaml` on Windows. Use `-help` for broker flags. The JVM entry point is `at.rocworks.MonsterKt`.

## Core listener defaults

| Endpoint | Built-in setting | How to enable or change it |
|---|---|---|
| MQTT TCP | 1883 | `TCP`, zero disables |
| MQTT TLS, WS and WSS | Off | Assign numeric ports to `TCPS`, `WS` or `WSS` and set up certificates where needed |
| NATS | Off | Set `NATS` to a port such as 4222 |
| Dashboard, GraphQL and REST | HTTP 4000 | `GraphQL.Port`, `GraphQL.Path`, `Dashboard.Enabled` and `RestApi.Enabled` |
| Broker MCP | Off | `MCP.Enabled` and `MCP.Port`, normally 3000 |
| Prometheus API | Off | `Prometheus.Enabled` and `Prometheus.Port`, normally 3001 |
| I3X | Off | `I3x.Enabled` and `I3x.Port`, normally 3002 |
| Redis protocol | Off | Enable the feature and listener, default port 6379 |
| Kafka and OPC UA servers | Device controlled | Create a server device and verify its assigned port |
| PeerLink | Off | `PeerLink.Enabled`, listener normally 1890 |

## Core startup and import options

| Option | Effect |
|---|---|
| `-config file` | Overrides `GATEWAY_CONFIG`, then the fallback `config.yaml`. Relative paths depend on the working directory. |
| `-cluster` | Starts Vert.x with Hazelcast. Configure shared storage and discovery first. |
| `-log FINE` | Temporarily increases logging. Review the content before sharing logs. |
| `-workerPoolSize n` | Sets the Vert.x worker pool. Measure blocking work before increasing it. |
| `-dashboardPath directory` | Selects built dashboard assets from the filesystem. |
| `-archiveConfigsMerge file.json` | Imports and updates archive definitions while retaining unrelated groups. |
| `-deviceConfigsMerge file.json` | Imports device definitions while keeping unrelated devices. Check enabled state and placement afterward. |
| `-archiveConfigs file.json` or `-deviceConfigs file.json` | **Full synchronization can delete omitted records.** Back up first. Use a complete export for the corresponding kind. |

Use only one import mode per kind. Keep imports private because exported connector records may contain credentials. Stage them on a separate configuration database. Check disabled devices, connection names and node assignments before activating imported records.

## Verify MQTT delivery on MonsterMQ Core

Use a disposable broker on an isolated network. The starter profile omits authentication. Install the Mosquitto client utilities on the test machine. Start the subscriber in one terminal and wait for the connection before publishing from a second terminal.

```sh
mosquitto_sub -h 127.0.0.1 -p 1883 -V mqttv5 -t 'lab/+/temperature' -v -C 1
```

```sh
mosquitto_pub -h 127.0.0.1 -p 1883 -V mqttv5 -q 1 -t lab/oven1/temperature -m '21.5' -r
```

Expect `lab/oven1/temperature 21.5`. Running the subscriber again should immediately replay the retained value. With the web API enabled, compare three independent reads after the broker has processed the message.

```sh
curl -fsS 'http://127.0.0.1:4000/api/v1/topics/lab/oven1/temperature?retained&raw'
curl -fsS 'http://127.0.0.1:4000/api/v1/topics/lab/oven1/temperature?raw'
curl -fsS 'http://127.0.0.1:4000/api/v1/topics/lab/%2B/temperature'
```

The first request reads retained bytes. The second requires a matching last-value store. The third returns matching values as JSON. Publish `22.0` without `-r`. The retained read should still return `21.5` while the last-value read advances to `22.0`. To clear only this test topic's retained value, send an empty retained publication.

```sh
mosquitto_pub -h 127.0.0.1 -p 1883 -t lab/oven1/temperature -r -n
```

## Identify a running MonsterMQ Core node

Open the dashboard at `http://127.0.0.1:4000/`. The following request uses the default GraphQL path. The POSIX shell examples assume the isolated starter profile. For protected instances supply an authorized bearer token over HTTPS.

```sh
curl -fsS http://127.0.0.1:4000/graphql -H 'Content-Type: application/json' \
  --data '{"query":"{ brokers { nodeId version isCurrent userManagementEnabled anonymousEnabled enabledFeatures } }"}'
```

Use the returned `nodeId` for device placement. A feature in `enabledFeatures` indicates capability. Check the associated listener, enabled device, connection status and traffic separately. A GraphQL HTTP 200 can contain top-level `errors` or a mutation result with `success: false`.

## Related guides

- [Users, ACLs and TLS](security.md)
- [MQTT delivery and sessions](mqtt.md)
- [YAML for listeners, security and storage](yaml-runtime.md)
- [Installation & Setup](../installation.md)
- [Running MonsterMQ as a Windows service](../windows-service.md)
- [Configuration Reference](../configuration.md)
