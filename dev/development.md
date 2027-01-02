# Development

This guide covers setting up a development environment, building MonsterMQ from source, contributing code, and extending functionality.

## Development Environment

### Prerequisites

- **Java 21+** (OpenJDK or Oracle JDK)
- **Maven 3.6+**
- **Git**
- **Python 3.9+** for `make.py`
- **Node.js and npm** plus a [dashboard checkout](https://github.com/vogler75/monster-mq-dashboard) for builds that include the dashboard
- **Docker** (optional, for testing)
- **IDE** (IntelliJ IDEA recommended for Kotlin)

### Setup

```bash
# Clone repository
git clone https://github.com/vogler75/monster-mq.git
cd monster-mq

# Build project
cd broker
mvn clean install

# Run tests
mvn test

# Run with development config (paths are relative to broker/)
cd ..
python make.py run -nk -- -config example-config.yaml -log FINE
```

## Building from Source

### Standard Build

```bash
cd broker

# Clean build
mvn clean package

# Skip tests for faster build
mvn clean package -DskipTests
```

For the broker bundle including the dashboard, run `python make.py build --broker`
from the repository root. See `python make.py help` for other commands.

### Setup Tool Tests

The setup tool in `setup/` needs Go 1.22+ and Node.js for its tests:

```bash
(cd setup && go test ./internal/...)
node --test setup/test/editor.test.js
```

## MQTT Bridging Terminology

The UI refers to MQTT "Bridges" when configuring outbound connections to remote brokers. Internally (GraphQL schema names, REST/JS identifiers, existing config fields) the historical term "mqttClient" / "client" is retained to avoid breaking existing integrations. Only user-facing labels, headings, buttons, tooltips, and notifications have been updated to say "Bridge" or "Bridges".

Retained internal identifiers (examples):
- GraphQL query names: `mqttClients`, mutations: `createMqttClient`, `toggleMqttClient`, etc.
- URL/query params: `?client=<name>`
- Element IDs / variable names: `client-*`

When extending functionality prefer continuing this pattern until a versioned API change can deprecate the old names.

