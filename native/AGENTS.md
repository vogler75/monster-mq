# Native broker build

Follow the Core repository's AGENTS.md. Keep native reflection fixes in the
build or metadata. Changes to GraphQL resolvers or schemas require prior
user approval under the Core rules.

## GraphQL reflection checks

Whenever you update the native build, GraalVM version, dependencies or
reflection metadata, verify GraphQL coverage again. A successful build
and broker startup can still leave GraphQL fields returning null.

1. Recompile the broker and build the native image from the repository root
   with `native\build-native.bat` on Windows or `sh native/build-native.sh` on
   Linux. Avoid `--skip-compile` when classes may have changed.
2. Check that `graphql_metadata()` in `native/build.py` runs on every build,
   including `--skip-compile`, and that Native Image reads both `config` and
   `work/graphql`. Keep generated files under ignored `native/work/`.
3. Compare the generated registrations with the compiled classes using the
   Python check below. Preserve JVM binary names including `$` for nested
   Kotlin classes. Never hard-code a class count. Review new resolver return
   types outside the scanned packages and add coverage where needed.
4. Run `python native/smoke.py --start` with the default ports free. Verify
   broker metrics, `brokerConfig` and `aggregatedMessages` on temporary SQLite
   data. Report any gaps or skipped checks. Do not stop a user's running
   broker without permission.

Run this in Python from the Core root after building.

```python
import json
from pathlib import Path

root = Path("broker/target/classes")
expected = {
    ".".join(p.relative_to(root).with_suffix("").parts)
    for p in (root / "at/rocworks").rglob("*.class")
    if "graphql" in p.relative_to(root).parts[:-1] and p.name != "package-info.class"
}
metadata = Path("native/work/graphql/reflect-config.json")
entries = json.loads(metadata.read_text(encoding="utf-8"))
registered = {
    e["name"] for e in entries if e.get("allPublicMethods") and e.get("allPublicFields")
}
assert expected and registered == expected, (expected - registered, registered - expected)
for model in ("BrokerMetrics", "MetricsResolver$BrokerConfig", "QueryResolver$AggregatedResult"):
    assert "at.rocworks.extensions.graphql." + model in registered, model
print(f"Verified {len(registered)} GraphQL classes")
```
