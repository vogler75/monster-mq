# MonsterMQ native broker

These scripts compile the Core broker's `at.rocworks.MonsterKt` entry point with
GraalVM Native Image. The executable runs without a JVM. Keep the files in
`native/dist` together when moving it, including any DLLs emitted by GraalVM.

Both platforms require Node.js, npm and the
[dashboard checkout](https://github.com/vogler75/monster-mq-dashboard)
at `../dashboard` relative to the Core repository. Each build runs
`npm run build` there, installing dependencies with `npm ci` if
`node_modules` is missing. It uses the current local sources, including
uncommitted edits, without pulling from Git.

## Windows x64

Install JDK 21, Maven, Python 3.9+ and the Visual Studio C++ x64 build tools
with a Windows SDK. Use GraalVM Community JDK 21.0.2+13.1 for Native Image.
Maven can continue to use a separate JDK 21 via `JAVA_HOME`.

From the repository root in cmd.exe, adjust the GraalVM path first.

```bat
set "GRAALVM_HOME=C:\Tools\graalvm-community-openjdk-21.0.2+13.1"
native\build-native.bat
python native\smoke.py --start
native\run-native.bat -config config.yaml
```

The batch file uses the current C++ environment or locates it with
`vswhere.exe`. If detection fails, use an x64 Native Tools command prompt.
On Windows the native broker uses the JDK resolver to avoid a startup stall
observed with the Vert.x DNS resolver on GraalVM 21. An explicit
`-Dvertx.disableDnsResolver` value takes precedence.

## Linux x64

Install a C compiler, glibc development headers and zlib development headers
in addition to Maven, JDK 21, Python 3 and the Linux GraalVM distribution.
Build on the target OS.

```sh
export GRAALVM_HOME=/opt/graalvm-community-openjdk-21.0.2+13.1
sh native/build-native.sh
python3 native/smoke.py --start
sh native/run-native.sh -config config.yaml
```

## Run and verify

The launchers change to `broker/` so relative paths for the YAML, keystore,
logs, HMI and SQLite work like the JVM broker. Keep credentials and the
keystore external. The native build does not read `broker/config.yaml`.
Use `-config config-default.yaml` for the repository's SQLite example.
The local PostgreSQL configuration requires a reachable database, a valid
keystore and free listener ports. Run only on a trusted network since the
example configurations can expose unauthenticated listeners.

* `python native/smoke.py --start` starts the executable with
  `broker/config-default.yaml` in a temporary working directory. It checks
  MQTT publish/subscribe, GraphQL broker configuration and metrics,
  `aggregatedMessages` on a temporary SQLite archive and the embedded HTML,
  GraphQL client and sidebar against `../dashboard/dist`, then stops the process.
  Leave ports 1883, 1884, 3000 and 4000 free.
* `python native/smoke.py --tls` checks an already running local broker on
  1883, 8883 and 4000. The loopback TLS probe accepts the development
  certificate without verifying its identity. Omit `--tls` for plain MQTT.
  The probe publishes a non-retained test message on a unique `test/` topic.
* `python native/smoke.py --full` includes those TLS and MQTT checks, plus
  WebSocket upgrades (1884 and 8083), a NATS greeting (4222), Redis PING
  (6379), dashboard HTML (4000) and MCP initialization (13000). Use this
  only when those services are configured and the dashboard is bundled.

## Build details

* `--skip-compile` reuses `broker/target/classes` after a Maven build.
  The dashboard is still rebuilt. Use this for dashboard-only updates.
  Maven still resolves the runtime classpath. Use `--offline` once the
  dependencies are cached. `--quick` selects `-Ob` for development.
  The compiler uses a 28 GiB heap limit and up to 14 processors. Allow
  enough memory for Maven, the C++ linker and other running applications.
* The classpath and an intermediate Maven POM live in ignored `native/work`.
  The native build omits the Snowflake JDBC driver and its shaded Tika
  classes, which fail Native Image initialization checks. It also omits
  the Truffle 25 JavaScript and Python engines and uses the SDK supplied
  by GraalVM 21. Use the JVM broker for those integrations and scripted flows.
  Feature flags still reflect the YAML. They do not prove an integration
  is available in the native executable.
* The build stages the compiled broker and fresh `../dashboard/dist` assets
  under `native/work/classes`. It excludes the previous Maven dashboard
  and local `config/brokers.json`. To override the embedded dashboard at
  runtime, pass `-dashboardPath` with an absolute directory.
* Use `--output-dir PATH` to build into another directory if a running
  broker has locked the default executable. The launchers use `native/dist`.
* Every build generates `native/work/graphql/reflect-config.json` from the
  staged class files in `at.rocworks` packages containing a `graphql` segment.
  GraphQL Java can access their public methods and fields, including getters
  on nested Kotlin classes. No manual registration is needed for new models
  in those packages. Recompile after adding classes. Models outside those
  packages may still need entries in `config/reflect-config.json`.
* Reflection, JNI and resource metadata in `config/` cover startup and the
  exercised protocols. When upgrading libraries, trace the JVM broker with
  the GraalVM JDK and repeat the probes against it. Review the generated
  entries before merging them into the checked-in JSON. Keep local settings,
  secrets and machine-specific paths out of metadata.
