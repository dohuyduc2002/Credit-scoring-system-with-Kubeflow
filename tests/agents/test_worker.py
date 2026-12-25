"""The alert worker against a real Kafka broker (KAFKA_HOME), a schema-registry stand-in, Postgres, the
real gateway and MCP servers, and a scripted model."""

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx
import psycopg
import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from ai_platform.agents.review.worker import Worker, consumer_config, serve_probes
from conftest import PROMPTS, free_port
from data_platform.streaming.codec import Registry
from fake_agent import PATH, agent_app


@pytest.fixture(scope="session")
def broker(tmp_path_factory):
    """One KRaft broker in a small heap."""
    home = os.environ.get("KAFKA_HOME")
    if not home:
        pytest.fail("set KAFKA_HOME to an unpacked Apache Kafka 4.x (see tests/agents/README.md)")
    base = tmp_path_factory.mktemp("kafka")
    port, controller = free_port(), free_port()
    config = base / "server.properties"
    config.write_text(
        f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:{controller}
listeners=PLAINTEXT://127.0.0.1:{port},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://127.0.0.1:{port}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={base}/logs
num.partitions=1
offsets.topic.num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
"""
    )
    env = os.environ | {"KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m", "LOG_DIR": str(base / "app-logs")}
    cluster = subprocess.run(
        [f"{home}/bin/kafka-storage.sh", "random-uuid"], env=env, check=True, capture_output=True, text=True
    ).stdout.split()[-1]
    subprocess.run(
        [f"{home}/bin/kafka-storage.sh", "format", "--standalone", "-t", cluster, "-c", str(config)],
        env=env,
        check=True,
        capture_output=True,
    )
    with (base / "broker.log").open("w") as log:
        process = subprocess.Popen(
            [f"{home}/bin/kafka-server-start.sh", str(config)], env=env, stdout=log, stderr=subprocess.STDOUT
        )
    bootstrap = f"127.0.0.1:{port}"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    deadline = time.monotonic() + 60
    while True:
        try:
            admin.list_topics(timeout=1)
            break
        except Exception:
            assert process.poll() is None and time.monotonic() < deadline, (base / "broker.log").read_text()
    yield bootstrap
    process.terminate()
    process.wait(timeout=30)


@pytest.fixture
def registry():
    """The two registry calls the codec makes: register a schema and fetch it by id."""
    schemas: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            schema = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["schema"]
            if schema not in schemas:
                schemas.append(schema)
            self._reply({"id": schemas.index(schema) + 1})

        def do_GET(self):
            index = int(self.path.rsplit("/", 1)[1]) - 1
            if 0 <= index < len(schemas):
                self._reply({"schema": schemas[index]})
            else:
                self.send_error(404)

        def _reply(self, body):
            data = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield Registry(f"http://127.0.0.1:{server.server_address[1]}")
    server.shutdown()
    server.server_close()


class Topics:
    def __init__(self, bootstrap: str, registry: Registry) -> None:
        suffix = uuid.uuid4().hex[:8]
        self.bootstrap, self.registry = bootstrap, registry
        self.alerts, self.dlq, self.group = f"alerts-{suffix}", f"dlq-{suffix}", f"group-{suffix}"
        admin = AdminClient({"bootstrap.servers": bootstrap})
        for future in admin.create_topics([NewTopic(t, 1, 1) for t in (self.alerts, self.dlq)]).values():
            future.result(10)
        self.producer = Producer({"bootstrap.servers": bootstrap})

    def send(self, value: bytes, key: bytes = b"100002") -> None:
        self.producer.produce(self.alerts, value, key)
        assert self.producer.flush(10) == 0

    def alert(self, sk_id: int = 100002, **changes) -> bytes:
        record = {
            "alert_id": str(uuid.uuid4()),
            "sk_id_curr": sk_id,
            "rule": "new_overdue",
            "observed_value": 1200.0,
            "threshold": 0.0,
            "event_timestamp": datetime(2026, 12, 1, tzinfo=UTC),
        } | changes
        return self.registry.encode("credit.risk-alerts", "risk_alert", record)

    def committed(self) -> int:
        consumer = Consumer({"bootstrap.servers": self.bootstrap, "group.id": self.group})
        deadline = time.monotonic() + 20
        try:
            while True:
                try:
                    return consumer.committed([TopicPartition(self.alerts, 0)], timeout=10)[0].offset
                except KafkaException:  # the group coordinator is still being elected on a new broker
                    assert time.monotonic() < deadline
                    time.sleep(0.2)
        finally:
            consumer.close()

    def dead_letters(self, wait: float = 20, count: int = 1) -> list[tuple[bytes, dict]]:
        """Read until `count` letters arrive or `wait` seconds pass."""
        consumer = Consumer(consumer_config(self.bootstrap, f"reader-{uuid.uuid4()}"))
        consumer.subscribe([self.dlq])
        found, deadline = [], time.monotonic() + wait
        while len(found) < count and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message and not message.error():
                found.append((message.key(), self.registry.decode(message.value())))
        consumer.close()
        return found


@pytest.fixture
def topics(broker, registry):
    return Topics(broker, registry)


def make_worker(topics, service, registry=None):
    return Worker(
        service,
        Consumer(consumer_config(topics.bootstrap, topics.group)),
        Producer({"bootstrap.servers": topics.bootstrap}),
        registry or topics.registry,
        topics.dlq,
        backoff=0.05,
    )


def consume_until(worker, topics, offset: int) -> None:
    errors = []

    def run():
        try:
            worker.run(topics.alerts)
        except Exception as error:
            errors.append(error)

    thread = threading.Thread(target=run)
    thread.start()
    deadline = time.monotonic() + 45
    while thread.is_alive() and topics.committed() < offset and time.monotonic() < deadline:
        time.sleep(0.2)
    worker.stopping.set()
    thread.join(30)
    assert not errors, errors
    assert topics.committed() == offset


def reviews(app_db) -> list[tuple]:
    with psycopg.connect(app_db) as conn:
        query = "select source, sk_id_curr, status, attempts from ops.credit_reviews order by created_at"
        return conn.execute(query).fetchall()


def test_alerts_are_reviewed_once_and_bad_ones_dead_lettered(topics, service, app_db, credit_api, model):
    credit_api.bureau_source = "stream"
    good = topics.alert()
    topics.send(good)
    topics.send(good)  # at-least-once delivery: the same alert again
    topics.send(b"not avro", b"junk")
    topics.send(topics.alert(rule="other_rule"))
    topics.send(topics.alert(sk_id=404404), b"404404")
    consume_until(make_worker(topics, service), topics, 5)

    assert reviews(app_db) == [("alert", 100002, "complete", 1)]
    letters = topics.dead_letters(count=3)
    assert [(key, letter["reason"].split(":")[0]) for key, letter in letters] == [
        (b"junk", "invalid_record"),
        (b"100002", "invalid_record"),
        (b"404404", "unknown_applicant"),
    ]
    assert letters[0][1]["payload"] == b"not avro" and letters[0][1]["source_offset"] == 2


def test_a_tool_outage_is_retried_then_dead_lettered(topics, service, app_db, credit_api):
    credit_api.status = 500
    topics.send(topics.alert())
    consume_until(make_worker(topics, service), topics, 1)
    [(_, letter)] = topics.dead_letters()
    assert letter["reason"].startswith("dependency_unavailable")
    assert len([1 for method, *_ in credit_api.requests if method == "GET"]) == 3
    assert reviews(app_db) == []


def test_nothing_is_committed_while_the_database_is_down(topics, service, credit_api):
    credit_api.bureau_source = "stream"
    topics.send(topics.alert())

    def unreachable(*_):
        raise psycopg.OperationalError("connection refused")

    service.store.get = unreachable
    with pytest.raises(psycopg.OperationalError):
        make_worker(topics, service).run(topics.alerts)
    assert topics.committed() < 0
    assert topics.dead_letters(wait=3) == []


def test_probe_reports_a_stalled_consumer(topics, service):
    worker = make_worker(topics, service)
    server = serve_probes(worker, port := free_port())
    url = f"http://127.0.0.1:{port}"
    assert httpx.get(f"{url}/healthz").status_code == 200
    assert "credit_review_dead_letters_total" in httpx.get(f"{url}/metrics").text
    worker.last_progress -= 3600
    assert httpx.get(f"{url}/healthz").status_code == 503
    server.shutdown()
    worker.consumer.close()


def test_the_worker_process_reviews_an_alert_and_stops_on_sigterm(
    topics, gateway, agent, review_db, app_db, credit_api, run_server, tmp_path
):
    credit_api.bureau_source = "stream"
    info = psycopg.conninfo.conninfo_to_dict(app_db)
    port = free_port()
    env = os.environ | {
        "APP_DB_HOST": info["host"],
        "APP_DB_PORT": str(info["port"]),
        "APP_DB_USER": info["user"],
        "APP_DB_NAME": info["dbname"],
        "EVIDENCE_MCP_URL": gateway.mcp("credit"),
        "GATEWAY_API_KEY": gateway.keys["REVIEW_SERVICE"],
        "AGENT_A2A_URL": run_server(agent_app(agent)) + PATH,
        "PROMPTS_DIR": str(PROMPTS),
        "LLM_MODEL_REVISION": "scripted",
        "KAFKA_BOOTSTRAP_SERVERS": topics.bootstrap,
        "KAFKA_GROUP_ID": topics.group,
        "KAFKA_ALERT_TOPIC": topics.alerts,
        "KAFKA_DLQ_TOPIC": topics.dlq,
        "SCHEMA_REGISTRY_URL": topics.registry.url,
        "PORT": str(port),
    }
    topics.send(topics.alert())
    log = tmp_path / "worker.log"
    with log.open("w") as output:
        process = subprocess.Popen(
            [sys.executable, "-m", "ai_platform.agents.review.worker"],
            cwd=Path(__file__).resolve().parents[2],
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
        )
    try:
        deadline = time.monotonic() + 40
        while topics.committed() < 1:
            assert process.poll() is None and time.monotonic() < deadline, log.read_text()
            time.sleep(0.3)
        assert httpx.get(f"http://127.0.0.1:{port}/healthz").status_code == 200
        process.terminate()
        assert process.wait(timeout=30) == 0, log.read_text()
    finally:
        process.kill()
    assert reviews(app_db) == [("alert", 100002, "complete", 1)]
