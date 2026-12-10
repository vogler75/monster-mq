# MonsterMQ Core — repository guidance

This repo contains the Kotlin/Vert.x MQTT broker. The Go Edge broker and the web dashboard are separate repositories.

## Before making changes

- **Never auto-commit.** Show the diff or status for review and ask before committing. Commit only after explicit user authorization, and do not add AI attribution to commit messages. Release tools can tag, push, or publish; don't run them without explicit authorization.
- **Preserve the GraphQL contract.** Core, Edge (where supported), the dashboard, and external clients share it. Prefer solutions that leave it unchanged. Before editing a `broker/src/main/resources/schema-*.graphqls` file or a GraphQL resolver, flag the proposed changes, explain why they're needed and what alternatives you considered, describe the impact on Edge, the dashboard, and external clients, and wait for explicit user approval.
- **Edit dashboard source in its own repo.** Check out [monster-mq-dashboard](https://github.com/vogler75/monster-mq-dashboard) one level above Core as `../dashboard`. From the Core repo root, create a local symlink with `ln -s ../dashboard dashboard`. Read that repo's `AGENTS.md` and `DESIGN.md` before editing. Never edit generated assets in `broker/src/main/resources/dashboard/`.

## Build and test

Use JDK 21 and Maven for the broker. Its entry point is [Monster.kt](broker/src/main/kotlin/Monster.kt); dependencies and versions are in [broker/pom.xml](broker/pom.xml).

From the repository root:

```sh
python make.py help              # Discover commands and options
python make.py build --broker    # Build broker bundle; needs the dashboard checkout and npm
python make.py run -nk           # Run an existing build without stopping other broker instances
```

Pass broker arguments after `--`. Add `-b` to build before starting (also needs the dashboard checkout and npm).

For broker-only builds and Kotlin tests, run these from `broker/`:

```sh
mvn clean package
mvn test
```

Python integration tests need a running, configured broker; see [tests/README_PYTEST.md](tests/README_PYTEST.md).

## When adding a feature flag

1. Declare the flag in [`Features.kt`](broker/src/main/kotlin/Features.kt) and add it to `Features.all`.
2. Add it under `properties.Features.properties` in [`broker/yaml-json-schema.json`](broker/yaml-json-schema.json).
3. Gate the relevant service or verticle deployment in `Monster.kt` with `Monster.isFeatureEnabled(...)`.
4. If the feature has GraphQL entry points, get approval **before** editing resolvers. Then gate each public resolver and return a disabled result appropriate to its existing contract. Gating deployment alone doesn't disable the API.
5. If the feature has a sidebar entry, set its `feature:` flag in the dashboard checkout's `src/js/sidebar.js`. The dashboard uses `Broker.enabledFeatures` to filter these entries.

## When working on devices or MQTT

- Device integrations use an Extension (cluster-aware coordinator) and a Connector (per-device verticle). Follow the [device integration guide](dev/plans/plan-device-integration.md), subject to the GraphQL approval rule above.
- For approved device config resolver changes, check both the query and mutation `deviceToMap()` mappings.
- MQTT publish **topics** must reject `+` and `#`; don't confuse them with subscription filters. Preserve validation across MQTT and GraphQL publishing paths.

## Find more detail

- [Developer docs and plans](dev/index.md), including the [development guide](dev/development.md)
- [Operator docs](doc/README.md), including [configuration](doc/configuration.md) and [MCP](doc/mcp.md)
- [Repo skills](.agents/skills/) for broker configuration, dashboard development, device integration, and GraphQL usage
