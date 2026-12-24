"""Test MQTT and GraphQL on loopback. Optionally start a disposable native broker."""
import argparse
import base64
import json
import os
import secrets
import socket
import ssl
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path


def connect(port):
    sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    if port in (8883, 8083):
        # Only for loopback with the development keystore's self-signed cert.
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        return context.wrap_socket(sock, server_hostname="localhost")
    return sock


def mqtt(port):
    # A unique, non-retained topic and a clean MQTT 3.1.1 session.
    client = b"native-" + secrets.token_hex(6).encode()
    topic = b"test/" + client
    with connect(port) as sock:
        with sock.makefile("rb") as stream:
            def send(header, body):
                # All test packets have a single-byte remaining length.
                sock.sendall(bytes([header, len(body)]) + body)

            def expect(expected):
                reply = stream.read(len(expected))
                if reply != expected:
                    raise RuntimeError(f"Expected {expected!r}, received {reply!r}")

            send(0x10, b"\0\4MQTT\4\2\0\x1e" + bytes([0, len(client)]) + client)
            expect(b"\x20\2\0\0")
            name = bytes([0, len(topic)]) + topic
            send(0x82, b"\0\1" + name + b"\0")
            expect(b"\x90\3\0\1\0")
            body = name + b"native smoke test"
            send(0x30, body)
            expect(bytes([0x30, len(body)]) + body)
            send(0xe0, b"")
    print(f"MQTT publish and subscribe passed on {port}")


def query_graphql(query):
    req = urllib.request.Request(
        "http://127.0.0.1:4000/graphql",
        data=json.dumps({"query": query}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as response:
        result = json.load(response)
    if result.get("errors"):
        raise RuntimeError(result["errors"])
    return result["data"]


def graphql():
    # Include nested getters used by the dashboard. The server can start even
    # if Native Image is missing reflection metadata for a response class.
    data = query_graphql("""{
        broker { nodeId version enabledFeatures metrics { messagesIn messagesOut timestamp } }
        brokerConfig { clustered postgresUrl crateDbUrl questDbUrl mongoDbUrl sqlitePath kafkaServers }
    }""")
    if not data["brokerConfig"] or data["broker"]["version"] in (None, "", "unknown"):
        raise RuntimeError("Missing broker configuration or version")
    print("GraphQL broker query passed", data["broker"]["version"])


def check_aggregation():
    result = query_graphql("""{
        aggregatedMessages(archiveGroup: "NativeSmoke", topics: ["test/native"],
            interval: FIVE_MINUTES, startTime: "2025-01-01T00:00:00Z", endTime: "2025-01-01T00:05:00Z") {
            columns rows interval startTime endTime topicCount rowCount
        }
    }""")["aggregatedMessages"]
    if result["topicCount"] != 1 or result["rowCount"] != len(result["rows"]):
        raise RuntimeError("Unexpected aggregation result")
    print("GraphQL aggregatedMessages passed")


def check(tls=False):
    mqtt(1883)
    if tls:
        mqtt(8883)
    graphql()


def services():
    for port in (1884, 8083):
        key = base64.b64encode(secrets.token_bytes(16))
        with connect(port) as sock, sock.makefile("rb") as stream:
            sock.sendall(b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n"
                         b"Upgrade: websocket\r\nSec-WebSocket-Protocol: mqtt\r\n"
                         b"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: " + key + b"\r\n\r\n")
            if not stream.readline().startswith(b"HTTP/1.1 101 "):
                raise RuntimeError(f"WebSocket upgrade failed on {port}")
    print("WebSocket upgrades passed on 1884 and 8083")
    with connect(4222) as sock, sock.makefile("rb") as stream:
        if not stream.readline().startswith(b"INFO "):
            raise RuntimeError("Missing NATS greeting")
    with connect(6379) as sock, sock.makefile("rb") as stream:
        sock.sendall(b"*1\r\n$4\r\nPING\r\n")
        if stream.readline() != b"+PONG\r\n":
            raise RuntimeError("Redis PING failed")
    print("NATS greeting and Redis PING passed")
    with urllib.request.urlopen("http://127.0.0.1:4000/", timeout=10) as response:
        if b"<html" not in response.read().lower():
            raise RuntimeError("Dashboard HTML missing")
    params = {"protocolVersion": "2024-11-05", "capabilities": {},
              "clientInfo": {"name": "native-smoke", "version": "1"}}
    request = urllib.request.Request(
        "http://127.0.0.1:13000/mcp",
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params}).encode(),
        headers={"Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        if not json.load(response)["result"]["protocolVersion"]:
            raise RuntimeError("MCP initialization failed")
    print("Dashboard and MCP initialization passed")


def check_embedded_dashboard(dist):
    # Compare against Vite's output independently of the native staging area.
    for asset in ("index.html", "js/graphql-client.js", "js/sidebar.js"):
        expected = (dist / asset).read_bytes()
        with urllib.request.urlopen(f"http://127.0.0.1:4000/{asset}", timeout=15) as response:
            if response.read() != expected:
                raise RuntimeError(f"Embedded {asset} differs from {dist / asset}")
    print("Embedded dashboard matches the local web build")


def isolated_test():
    here = Path(__file__).resolve().parent
    exe = here / "dist" / ("monstermq.exe" if os.name == "nt" else "monstermq")
    config = here.parent / "broker/config-default.yaml"
    # Avoid sending test messages to another instance.
    for port in (1883, 1884, 3000, 4000):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", port))
    with tempfile.TemporaryDirectory() as work:
        log = Path(work) / "broker.log"
        archives = Path(work) / "archives.json"
        archives.write_text(json.dumps([{"Name": "NativeSmoke", "TopicFilter": ["test/native"],
                                         "ArchiveType": "SQLITE"}]), encoding="utf-8")
        with log.open("wb") as out, subprocess.Popen(
            [str(exe), "-config", str(config), "-archiveConfigsMerge", str(archives)],
            cwd=work, stdout=out, stderr=subprocess.STDOUT
        ) as process:
            try:
                deadline = time.monotonic() + 60
                while process.poll() is None and time.monotonic() < deadline:
                    output = log.read_text(encoding="utf-8", errors="replace")
                    if "The Monster is ready" in output and "GraphQL server started" in output:
                        check()
                        check_aggregation()
                        check_embedded_dashboard(here.parent.parent / "dashboard/dist")
                        return
                    time.sleep(0.25)
                raise RuntimeError("Native broker did not reach readiness")
            except Exception:
                print(log.read_text(encoding="utf-8", errors="replace"))
                raise
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--tls", action="store_true", help="also check MQTT with TLS on 8883")
    mode.add_argument("--full", action="store_true", help="also check TLS, WS, WSS, Redis, NATS, dashboard and MCP")
    mode.add_argument("--start", action="store_true", help="launch with config-default.yaml and temporary SQLite data")
    args = parser.parse_args()
    if args.start:
        isolated_test()
    else:
        check(args.tls or args.full)
        if args.full:
            services()
