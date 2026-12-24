"""Build the main MonsterMQ entry point with GraalVM Native Image."""
import argparse
import json
import os
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

HERE = Path(__file__).resolve().parent
BROKER = HERE.parent / "broker"
WORK = HERE / "work"
CLASSES = BROKER / "target/classes"
WINDOWS = os.name == "nt"
MAIN = "at.rocworks.MonsterKt"
sys.path.insert(0, str(HERE.parent / "scripts"))
from mmqlib.proc import CommandError
from tasks.common import Repo, npm_build, stamp_git_sha


def stage_classes():
    dashboard = HERE.parent.parent / "dashboard"
    if not (dashboard / "package.json").is_file():
        sys.exit(f"Missing dashboard checkout at {dashboard}. Clone monster-mq-dashboard there.")
    npm_build(dashboard)
    web = dashboard / "dist"
    if not (web / "index.html").is_file():
        sys.exit(f"Dashboard build did not produce {web / 'index.html'}")

    # Keep the JVM output untouched. A clean native classpath also drops old
    # hashed assets that incremental Maven resource copying can leave behind.
    staged = WORK / "classes"
    if staged.exists():
        shutil.rmtree(staged)
    shutil.copytree(CLASSES, staged, ignore=shutil.ignore_patterns("dashboard"))
    shutil.copytree(web, staged / "dashboard")
    # As in the Core build, never embed the developer's broker connections.
    (staged / "dashboard/config/brokers.json").unlink(missing_ok=True)
    return staged


def graphql_metadata(classes, output):
    # GraphQL Java reads Kotlin properties through public getters. Use the
    # JVM binary names so nested classes such as MetricsResolver$BrokerConfig
    # and models in new GraphQL subpackages are included automatically.
    names = sorted(
        ".".join(path.relative_to(classes).with_suffix("").parts)
        for path in classes.glob("at/rocworks/**/graphql/**/*.class")
        if path.name != "package-info.class"
    )
    if not names:
        sys.exit(f"No compiled GraphQL classes found in {classes}")
    entries = [{"name": name, "allPublicMethods": True, "allPublicFields": True}
               for name in names]
    output.mkdir(parents=True, exist_ok=True)
    (output / "reflect-config.json").write_text(json.dumps(entries, indent=2) + "\n", encoding="utf-8")
    print(f"Registered {len(names)} GraphQL classes for reflection", flush=True)


def classpath(mvn, classes):
    # Resolve a runtime-only graph. Removing optional roots before resolution
    # also drops their transitive dependencies without losing shared libraries.
    pom = ET.parse(BROKER / "pom.xml")
    ns = "{http://maven.apache.org/POM/4.0.0}"
    ET.register_namespace("", ns[1:-1])
    deps = pom.find(ns + "dependencies")
    for dep in list(deps):
        key = (dep.findtext(ns + "groupId"), dep.findtext(ns + "artifactId"))
        if key in {("net.snowflake", "snowflake-jdbc-thin"),
                   ("org.graalvm.polyglot", "js"), ("org.graalvm.polyglot", "python")}:
            deps.remove(dep)
    pom.write(WORK / "pom.xml", encoding="utf-8")
    # Match the broker's exclusion of the conflicting Netty 4.1 codec.
    subprocess.run([*mvn, "dependency:build-classpath", "-DincludeScope=runtime",
                    "-DexcludeArtifactIds=netty-codec,nativeimage,word,collections",
                    "-Dmdep.outputFile=runtime.txt"], cwd=WORK, check=True)
    jars = (WORK / "runtime.txt").read_text().strip().split(os.pathsep)
    paths = [classes, *map(Path, jars)]
    cp = os.pathsep.join(p.as_posix() for p in paths)
    (WORK / "classpath.args").write_text(f'-cp "{cp}"\n', encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skip-compile", action="store_true", help="reuse compiled broker classes")
    parser.add_argument("--offline", action="store_true", help="use Maven's local cache only")
    parser.add_argument("--quick", action="store_true", help="build with reduced optimization")
    parser.add_argument("--output-dir", type=Path, default=HERE / "dist", help="directory for executable and libraries")
    args = parser.parse_args()
    image = "native-image.cmd" if WINDOWS else "native-image"
    home = os.environ.get("GRAALVM_HOME")
    if not home:
        found = shutil.which(image)
        home = Path(found).parent.parent if found else os.environ.get("JAVA_HOME", "")
    exe = Path(home) / "bin" / image
    if not exe.is_file():
        parser.error("Set GRAALVM_HOME to GraalVM Community JDK 21 or put native-image on PATH")
    mvn = ["mvn.cmd" if WINDOWS else "mvn"]
    if args.offline:
        mvn.append("-o")
    WORK.mkdir(exist_ok=True)
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if not args.skip_compile:
        # Match the version reported by the normal make.py broker build.
        stamp_git_sha(Repo(HERE.parent))
        subprocess.run([*mvn, "compile"], cwd=BROKER, check=True)
    if not (CLASSES / "at/rocworks/MonsterKt.class").is_file():
        parser.error("Missing broker classes, build again without --skip-compile")
    classes = stage_classes()
    graphql_metadata(classes, WORK / "graphql")
    classpath(mvn, classes)
    options = ["-Ob"] if args.quick else []
    threads = min(14, os.cpu_count() or 1)
    subprocess.run([str(exe), *options, "-J-Xmx28g", f"-J-XX:ActiveProcessorCount={threads}", "-J-XX:+UseParallelGC",
                    "--no-fallback", "-march=compatibility", "--enable-url-protocols=http,https",
                    "-H:+UnlockExperimentalVMOptions", "-H:ConfigurationFileDirectories=config,work/graphql",
                    "@netty.args", "-H:-UnlockExperimentalVMOptions", "@work/classpath.args",
                    "-o", (output / "monstermq").as_posix(), MAIN], cwd=HERE, check=True)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
    except CommandError as error:
        sys.exit(str(error))
