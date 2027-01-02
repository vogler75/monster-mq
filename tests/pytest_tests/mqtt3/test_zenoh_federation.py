"""Two-broker Zenoh federation acceptance tests.

The suite starts two brokers from broker/target (after "mvn package" in broker/) and stops them
again. They are Zenoh peers on the loopback interface, so no router is needed.

Set ZENOH_BROKER_A_PORT and ZENOH_BROKER_B_PORT to test two running brokers instead. Both must
use the same Zenoh prefix/router and distinct NodeName values.
"""

import json
import os
import shutil
import socket
import subprocess
import threading
import time
import uuid

import paho.mqtt.client as mqtt
import pytest


pytestmark = [pytest.mark.mqtt3, pytest.mark.integration, pytest.mark.external]


BROKER_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../../broker"))


def _java():
    home = os.getenv("JAVA_HOME")
    return os.path.join(home, "bin", "java") if home else shutil.which("java")


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _start_broker(work_dir, name, listen, connect):
    port = _free_port()
    home = work_dir / name
    home.mkdir()
    config = {
        "NodeName": name,
        "TCP": port,
        "DefaultStoreType": "SQLITE",
        "SQLite": {"Path": str(home)},
        "Zenoh": {
            "Enabled": True,
            "Mode": "peer",
            "Connect": connect,
            "Config": {
                "listen": {"endpoints": [listen]},
                "scouting": {"multicast": {"enabled": False}},
            },
        },
    }
    for service in ("GraphQL", "MCP", "Metrics", "Dashboard"):
        config[service] = {"Enabled": False}
    # JSON is valid YAML
    config_file = work_dir / f"{name}.yaml"
    config_file.write_text(json.dumps(config))
    class_path = os.pathsep.join(os.path.join(BROKER_DIR, "target", p) for p in ("classes", "dependencies/*"))
    with open(work_dir / f"{name}.log", "w") as log:
        process = subprocess.Popen(
            [_java(), "-cp", class_path, "at.rocworks.MonsterKt", "-config", str(config_file)],
            cwd=home, stdout=log, stderr=subprocess.STDOUT,
        )
    return process, port


def _wait_until_started(process, port, log_file):
    deadline = time.time() + 60
    while time.time() < deadline and process.poll() is None:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            time.sleep(0.2)
    pytest.fail(f"The broker did not start:\n{log_file.read_text()[-4000:]}")


@pytest.fixture(scope="module")
def brokers(tmp_path_factory):
    a = os.getenv("ZENOH_BROKER_A_PORT")
    b = os.getenv("ZENOH_BROKER_B_PORT")
    if a and b:
        host = os.getenv("MQTT_BROKER", "localhost")
        yield (host, int(a)), (host, int(b))
        return
    if not _java() or not os.path.isdir(os.path.join(BROKER_DIR, "target", "dependencies")):
        pytest.skip("Build the broker, or set ZENOH_BROKER_A_PORT and ZENOH_BROKER_B_PORT")

    work_dir = tmp_path_factory.mktemp("zenoh")
    endpoint = f"tcp/127.0.0.1:{_free_port()}"
    started = []
    try:
        started.append(_start_broker(work_dir, "zenoh-a", endpoint, []))
        started.append(_start_broker(work_dir, "zenoh-b", "tcp/127.0.0.1:0", [endpoint]))
        for name, (process, port) in zip(("zenoh-a", "zenoh-b"), started):
            _wait_until_started(process, port, work_dir / f"{name}.log")
        # A peer tries an address again after a second if the other broker was slower
        time.sleep(3)
        yield tuple(("127.0.0.1", port) for _, port in started)
    finally:
        for process, _ in started:
            process.terminate()
        for process, _ in started:
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()


def _client(name, address, broker_config):
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        f"{name}-{uuid.uuid4().hex[:8]}",
        protocol=mqtt.MQTTv311,
    )
    client.username_pw_set(broker_config["username"], broker_config["password"])
    connected = threading.Event()
    client.on_connect = lambda _c, _u, _f, reason, _p=None: connected.set() if reason == 0 else None
    client.connect(*address)
    client.loop_start()
    assert connected.wait(5), f"{name} did not connect to {address}"
    return client


def test_bidirectional_delivery_without_echo(broker_config, brokers):
    broker_a, broker_b = brokers
    topic_ab = f"test/zenoh/{uuid.uuid4().hex}/a-to-b"
    topic_ba = f"test/zenoh/{uuid.uuid4().hex}/b-to-a"
    received_a, received_b = [], []
    sub_a = _client("zenoh-sub-a", broker_a, broker_config)
    sub_b = _client("zenoh-sub-b", broker_b, broker_config)
    pub_a = _client("zenoh-pub-a", broker_a, broker_config)
    pub_b = _client("zenoh-pub-b", broker_b, broker_config)
    try:
        sub_a.on_message = lambda _c, _u, msg: received_a.append((msg.topic, msg.payload))
        sub_b.on_message = lambda _c, _u, msg: received_b.append((msg.topic, msg.payload))
        sub_a.subscribe(topic_ba, qos=1)
        sub_b.subscribe(topic_ab.rsplit("/", 1)[0] + "/#", qos=1)
        time.sleep(0.5)

        pub_a.publish(topic_ab, b"from-a", qos=1).wait_for_publish(5)
        pub_b.publish(topic_ba, b"from-b", qos=1).wait_for_publish(5)
        deadline = time.time() + 5
        while time.time() < deadline and (len(received_a) < 1 or len(received_b) < 1):
            time.sleep(0.05)

        assert received_a == [(topic_ba, b"from-b")]
        assert received_b == [(topic_ab, b"from-a")]
        time.sleep(0.5)
        assert len(received_a) == len(received_b) == 1
    finally:
        for client in (sub_a, sub_b, pub_a, pub_b):
            client.loop_stop()
            client.disconnect()


def test_retained_message_is_available_on_remote_broker(broker_config, brokers):
    broker_a, broker_b = brokers
    topic = f"test/zenoh/{uuid.uuid4().hex}/retained"
    publisher = _client("zenoh-retained-pub", broker_a, broker_config)
    subscriber = None
    try:
        publisher.publish(topic, b"retained-over-zenoh", qos=1, retain=True).wait_for_publish(5)
        time.sleep(1)
        received = []
        subscriber = _client("zenoh-retained-sub", broker_b, broker_config)
        subscriber.on_message = lambda _c, _u, msg: received.append(msg)
        subscriber.subscribe(topic, qos=1)
        deadline = time.time() + 5
        while time.time() < deadline and not received:
            time.sleep(0.05)
        assert len(received) == 1
        assert received[0].payload == b"retained-over-zenoh"
        assert received[0].retain
    finally:
        publisher.publish(topic, b"", qos=1, retain=True).wait_for_publish(5)
        publisher.loop_stop()
        publisher.disconnect()
        if subscriber:
            subscriber.loop_stop()
            subscriber.disconnect()


def test_denied_system_topic_stays_local(broker_config, brokers):
    broker_a, broker_b = brokers
    topic = f"$SYS/test/zenoh/{uuid.uuid4().hex}"
    received = []
    subscriber = _client("zenoh-denied-sub", broker_b, broker_config)
    publisher = _client("zenoh-denied-pub", broker_a, broker_config)
    try:
        subscriber.on_message = lambda _c, _u, msg: received.append(msg)
        subscriber.subscribe(topic, qos=0)
        time.sleep(0.5)
        publisher.publish(topic, b"must-stay-local", qos=0).wait_for_publish(5)
        time.sleep(1)
        assert received == []
    finally:
        publisher.loop_stop()
        publisher.disconnect()
        subscriber.loop_stop()
        subscriber.disconnect()
