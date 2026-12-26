"""Local single-node copy of the pipeline, configured from the repository's own manifests.

PostgreSQL (roles from 10-databases.sh), Kafka in KRaft mode, a schema registry stand-in,
Kafka Connect standalone with the connector of connectors.yaml, a Flink standalone cluster
with the flinkConfiguration of flink.yaml, checkpoints on a moto S3 server, ClickHouse, the
feature writer and a stand-in for Feast's push endpoint.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections.abc import Callable
from pathlib import Path

import boto3
import yaml
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from data_platform.streaming.codec import Registry
from data_platform.streaming.topics import SOURCE_GROUP, SOURCE_TOPICS
from tests.data_platform.servers import _binary, _free_port, start_clickhouse

ROOT = Path(__file__).resolve().parents[3]
STREAMING = ROOT / "infra" / "kubernetes" / "streaming"
JOB = ROOT / "data_platform" / "streaming" / "flink" / "job.py"
_LOCAL = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def manifest(file: str, kind: str, name: str | None = None) -> dict:
    for document in yaml.safe_load_all((STREAMING / file).read_text()):
        if document["kind"] == kind and name in (None, document["metadata"]["name"]):
            return document
    raise LookupError(f"{kind} {name} in {file}")


def http(url: str) -> object:
    with _LOCAL.open(url, timeout=10) as response:
        return json.load(response)


def wait(condition: Callable[[], object], what: str, timeout: float = 120.0) -> object:
    deadline, last = time.monotonic() + timeout, None
    while time.monotonic() < deadline:
        try:
            result = condition()
            if result:
                return result
        except (OSError, AssertionError) as error:
            last = error
        time.sleep(0.5)
    raise AssertionError(f"timed out waiting for {what}: {last}")


def _flatten(tree: dict, prefix: str = "") -> dict:
    flat = {}
    for key, value in tree.items():
        if isinstance(value, dict):
            flat |= _flatten(value, f"{prefix}{key}.")
        else:
            flat[f"{prefix}{key}"] = value
    return flat


def _properties(path: Path, values: dict) -> Path:
    def text(value: object) -> str:
        return str(value).lower() if isinstance(value, bool) else str(value)

    path.write_text("".join(f"{key}={text(value)}\n" for key, value in values.items()))
    return path


class Stack:
    def __init__(self, home: Path, work: Path, flink_python: str) -> None:
        self.home, self.work, self.flink_python = home, work, flink_python
        self.processes: dict[str, subprocess.Popen] = {}
        self.closers: list[Callable[[], None]] = []
        (work / "logs").mkdir(parents=True, exist_ok=True)
        self.env = {k: v for k, v in os.environ.items() if not k.lower().endswith("_proxy")}
        self.env.pop("JAVA_TOOL_OPTIONS", None)
        self.env |= {"PYTHONPATH": str(ROOT), "no_proxy": "127.0.0.1,localhost"}

    # --- processes -----------------------------------------------------------------------

    def spawn(self, name: str, command: list, extra: dict | None = None) -> None:
        log = (self.work / "logs" / f"{name}.log").open("a")
        self.processes[name] = subprocess.Popen(
            [str(part) for part in command],
            env=self.env | (extra or {}),
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def stop(self, name: str, kill: bool = False) -> None:
        process = self.processes.pop(name, None)
        if process is None:
            return
        try:
            os.killpg(process.pid, signal.SIGKILL if kill else signal.SIGTERM)
            process.wait(timeout=60)
        except ProcessLookupError:
            pass
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()

    def close(self) -> None:
        for name in reversed(list(self.processes)):
            self.stop(name, kill=name.startswith("flink"))
        for close in reversed(self.closers):
            close()

    # --- services ------------------------------------------------------------------------

    def start(self) -> None:
        self._clickhouse()
        self._postgres()
        self._kafka()
        self._python_servers()

    def _clickhouse(self) -> None:
        server = start_clickhouse()
        self.clickhouse_env = next(server)
        self.closers.append(lambda: next(server, None))
        self.env |= self.clickhouse_env

    def _postgres(self) -> None:
        directory = Path(tempfile.mkdtemp(prefix="pg-stream-", dir="/var/tmp"))
        as_user = ["runuser", "-u", "postgres", "--"] if os.geteuid() == 0 else []
        if as_user:
            shutil.chown(directory, "postgres")
        data, port = directory / "data", _free_port()

        def pg(*command: object) -> None:
            subprocess.run([*as_user, *map(str, command)], check=True, stdout=subprocess.DEVNULL)

        pg(_binary("initdb"), "-D", data, "-A", "trust", "-U", "postgres", "--no-locale",
           "-E", "UTF8")  # fmt: skip
        pg(_binary("pg_ctl"), "-D", data, "-l", directory / "server.log", "-w", "start", "-o",
           f"-p {port} -k {directory} -c listen_addresses=127.0.0.1 -c wal_level=logical")  # fmt: skip

        def close() -> None:
            pg(_binary("pg_ctl"), "-D", data, "-m", "immediate", "stop")
            shutil.rmtree(directory, ignore_errors=True)

        self.closers.append(close)
        # The cluster's own init script creates the debezium role, database and grants.
        script = ROOT / "infra/kubernetes/data-platform/10-databases.sh"
        passwords = {
            name: "local-only" for name in re.findall(r"getenv \w+ (\w+)", script.read_text())
        }
        subprocess.run(
            ["bash", str(script)],
            env=self.env | passwords | {"PGHOST": "127.0.0.1", "PGPORT": str(port),
                                        "POSTGRES_USER": "postgres", "POSTGRES_DB": "postgres"},  # fmt: skip
            check=True,
            capture_output=True,
        )
        self.source_env = {
            "SOURCE_DB_HOST": "127.0.0.1", "SOURCE_DB_PORT": str(port),
            "SOURCE_DB_NAME": "homecredit",
        }  # fmt: skip
        self.env |= self.source_env

    def _kafka(self) -> None:
        kafka, port, controller = self.home / "kafka", _free_port(), _free_port()
        self.bootstrap = f"127.0.0.1:{port}"
        config = _properties(self.work / "kafka.properties", {
            "process.roles": "broker,controller", "node.id": 1,
            "controller.quorum.voters": f"1@127.0.0.1:{controller}",
            "controller.listener.names": "CONTROLLER",
            "listeners": f"PLAINTEXT://127.0.0.1:{port},CONTROLLER://127.0.0.1:{controller}",
            "advertised.listeners": f"PLAINTEXT://127.0.0.1:{port}",
            "listener.security.protocol.map": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            "log.dirs": self.work / "kafka-logs", "auto.create.topics.enable": False,
            "offsets.topic.replication.factor": 1, "offsets.topic.num.partitions": 4,
            "transaction.state.log.replication.factor": 1, "transaction.state.log.min.isr": 1,
            "transaction.state.log.num.partitions": 4, "group.initial.rebalance.delay.ms": 0,
        })  # fmt: skip
        heap = {"KAFKA_HEAP_OPTS": "-Xms256m -Xmx384m", "LOG_DIR": str(self.work / "logs")}
        cluster = subprocess.run(
            [kafka / "bin/kafka-storage.sh", "random-uuid"], env=self.env | heap,
            capture_output=True, text=True, check=True,
        ).stdout.split()[-1]  # fmt: skip
        subprocess.run(
            [kafka / "bin/kafka-storage.sh", "format", "-t", cluster, "-c", config],
            env=self.env | heap, check=True, capture_output=True,
        )  # fmt: skip
        self.spawn("kafka", [kafka / "bin/kafka-server-start.sh", config], heap)
        self.admin = AdminClient({"bootstrap.servers": self.bootstrap, "log_level": 0})
        wait(lambda: self._alive("kafka") and self._brokers(), "Kafka", 60)
        topics = [
            NewTopic(d["spec"]["topicName"], d["spec"]["partitions"], 1,
                     config={k: str(v) for k, v in d["spec"]["config"].items()})  # fmt: skip
            for d in yaml.safe_load_all((STREAMING / "topics.yaml").read_text())
        ]
        for future in self.admin.create_topics(topics).values():
            future.result(30)

    def _brokers(self) -> bool:
        try:
            return bool(self.admin.list_topics(timeout=2).brokers)
        except Exception:  # librdkafka raises its own type while the broker starts
            return False

    def _alive(self, name: str) -> bool:
        if self.processes[name].poll() is not None:
            log = (self.work / "logs" / f"{name}.log").read_text()[-4000:]
            raise RuntimeError(f"{name} exited:\n{log}")
        return True

    def _python_servers(self) -> None:
        registry, store, s3 = _free_port(), _free_port(), _free_port()
        self.registry_url = f"http://127.0.0.1:{registry}"
        self.store_url = f"http://127.0.0.1:{store}"
        self.s3_url = f"http://127.0.0.1:{s3}"
        tests = ROOT / "tests" / "streaming"
        self.spawn("registry", [sys.executable, tests / "registry.py", registry])
        self.spawn("online-store", [sys.executable, tests / "online_store.py", store])
        self.spawn("s3", [sys.executable, "-m", "moto.server", "-H", "127.0.0.1", "-p", s3])
        keys = {"AWS_ACCESS_KEY_ID": "local", "AWS_SECRET_ACCESS_KEY": "local-only"}
        self.env |= keys
        client = boto3.client("s3", endpoint_url=self.s3_url, region_name="us-east-1",
                              aws_access_key_id="local", aws_secret_access_key="local-only")  # fmt: skip
        wait(lambda: self._alive("s3") and self._bucket(client), "moto", 30)
        wait(lambda: http(f"{self.registry_url}/subjects") is not None, "schema registry", 30)
        self.s3 = client
        self.registry = Registry(self.registry_url)

    @staticmethod
    def _bucket(client) -> bool:
        try:
            client.create_bucket(Bucket="credit-lake")
            return True
        except Exception:  # botocore connection errors until the server listens
            return False

    # --- Connect -------------------------------------------------------------------------

    def start_connect(self) -> None:
        cluster = manifest("connect.yaml", "KafkaConnect")["spec"]["config"]
        rest = _free_port()
        worker = {k: v for k, v in cluster.items() if not k.endswith("replication.factor")} | {
            "bootstrap.servers": self.bootstrap,
            "offset.storage.file.filename": self.work / "connect.offsets",
            "offset.flush.interval.ms": 1000,
            "plugin.path": self.home / "plugins",
            "listeners": f"http://127.0.0.1:{rest}",
            "key.converter.schema.registry.url": self.registry_url,
            "value.converter.schema.registry.url": self.registry_url,
        }
        source = manifest("connectors.yaml", "KafkaConnector", "loan-system-source")["spec"]
        connector = source["config"] | {
            "name": "loan-system-source",
            "connector.class": source["class"],
            "tasks.max": source["tasksMax"],
            "heartbeat.interval.ms": 1000,
        }
        self.spawn(
            "connect",
            [self.home / "kafka/bin/connect-standalone.sh",
             _properties(self.work / "worker.properties", worker),
             _properties(self.work / "source.properties", connector)],
            {"KAFKA_HEAP_OPTS": "-Xms256m -Xmx384m", "LOG_DIR": str(self.work / "logs"),
             "SOURCE_DB_USER": "debezium", "SOURCE_DB_PASSWORD": "local-only"},
        )  # fmt: skip
        status = f"http://127.0.0.1:{rest}/connectors/loan-system-source/status"

        def running() -> bool:
            self._alive("connect")
            tasks = http(status)["tasks"]
            assert not tasks or tasks[0]["state"] != "FAILED", tasks[0].get("trace")
            return bool(tasks) and tasks[0]["state"] == "RUNNING"

        wait(running, "the Debezium task", 90)

    # --- Flink ---------------------------------------------------------------------------

    def start_flink(self) -> None:
        conf = self.work / "flink-conf"
        if not conf.exists():
            shutil.copytree(self.home / "flink/conf", conf)
            self.rest_port = _free_port()
            declared = manifest("flink.yaml", "FlinkDeployment")["spec"]["flinkConfiguration"]
            config = {k: v for k, v in declared.items() if not k.startswith("high-availability")}
            config |= {
                "execution.checkpointing.interval": "2s",
                "s3.endpoint": self.s3_url,
                "python.executable": self.flink_python,
                "python.client.executable": self.flink_python,
                "jobmanager.rpc.address": "127.0.0.1",
                "jobmanager.rpc.port": _free_port(),
                "jobmanager.bind-host": "127.0.0.1",
                "taskmanager.bind-host": "127.0.0.1",
                "taskmanager.host": "127.0.0.1",
                "rest.address": "127.0.0.1",
                "rest.bind-address": "127.0.0.1",
                "rest.port": self.rest_port,
                "jobmanager.memory.process.size": "768m",
                "taskmanager.memory.process.size": "1280m",
                "restart-strategy.type": "fixed-delay",
                "restart-strategy.fixed-delay.attempts": "5",
                "restart-strategy.fixed-delay.delay": "1s",
            }
            # Keep the distribution's defaults (the JVM --add-opens flags among them).
            shipped = _flatten(yaml.safe_load((conf / "config.yaml").read_text()))
            (conf / "config.yaml").write_text(yaml.safe_dump(shipped | config))
        self.spawn("flink-jm", [self.home / "flink/bin/jobmanager.sh", "start-foreground"],
                   self._flink_env())  # fmt: skip
        self.spawn("flink-tm", [self.home / "flink/bin/taskmanager.sh", "start-foreground"],
                   self._flink_env())  # fmt: skip
        url = f"http://127.0.0.1:{self.rest_port}/overview"
        wait(lambda: http(url)["taskmanagers"] == 1, "the Flink cluster", 90)

    def _flink_env(self) -> dict:
        return {
            "FLINK_CONF_DIR": str(self.work / "flink-conf"),
            "FLINK_LOG_DIR": str(self.work / "logs"),
            "KAFKA_BOOTSTRAP_SERVERS": self.bootstrap,
            "SCHEMA_REGISTRY_URL": self.registry_url,
        }

    def flink(self, *args: object) -> str:
        done = subprocess.run(
            [str(self.home / "flink/bin/flink"), *map(str, args)],
            env=self.env | self._flink_env(), capture_output=True, text=True, timeout=180,
        )  # fmt: skip
        assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
        return done.stdout

    def submit(self, parallelism: int = 2, restore: str | None = None) -> str:
        restored = ["-s", restore] if restore else []
        out = self.flink("run", "-d", *restored, "-p", parallelism, "-py", JOB)
        self.job_id = out.split("JobID ")[1].split()[0]
        wait(self.job_running, "the job", 90)
        return self.job_id

    def rest(self, path: str) -> dict:
        return http(f"http://127.0.0.1:{self.rest_port}{path}")

    def job_running(self) -> bool:
        job = self.rest(f"/jobs/{self.job_id}")
        assert job["state"] != "FAILED", self.rest(f"/jobs/{self.job_id}/exceptions")
        return job["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in job["vertices"])

    def completed_checkpoints(self) -> tuple[int, str | None]:
        stats = self.rest(f"/jobs/{self.job_id}/checkpoints")
        latest = stats["latest"].get("completed") or {}
        return stats["counts"]["completed"], latest.get("external_path")

    def checkpoint_twice(self) -> None:
        """Two more checkpoints: everything processed by now is committed to the sinks."""
        start = self.completed_checkpoints()[0]
        wait(lambda: self.completed_checkpoints()[0] >= start + 2, "checkpoints", 60)

    # --- writer --------------------------------------------------------------------------

    def start_writer(self) -> None:
        self.spawn(
            "writer",
            [sys.executable, "-m", "data_platform.streaming.writer"],
            {"KAFKA_BOOTSTRAP_SERVERS": self.bootstrap, "SCHEMA_REGISTRY_URL": self.registry_url,
             "FEAST_SERVER_URL": self.store_url,
             "HEARTBEAT_FILE": str(self.work / "writer.alive")},
        )  # fmt: skip

    def online(self, source: str = "applicant_bureau_push") -> dict[int, dict]:
        rows = http(f"{self.store_url}/rows").get(source, {})
        return {int(k): v for k, v in rows.items()}

    # --- Kafka ---------------------------------------------------------------------------

    def consume(self, topic: str, raw: bool = False) -> list:
        """Every committed record of a topic, in partition order."""
        consumer = Consumer({
            "bootstrap.servers": self.bootstrap, "group.id": f"test-{time.monotonic_ns()}",
            "enable.auto.commit": False, "isolation.level": "read_committed",
            "enable.partition.eof": True,
        })  # fmt: skip
        partitions = list(consumer.list_topics(topic, timeout=10).topics[topic].partitions)
        consumer.assign([TopicPartition(topic, p, 0) for p in partitions])
        done, records, deadline = set(), [], time.monotonic() + 30
        while len(done) < len(partitions) and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                done.add(message.partition())  # end of partition
                continue
            done.discard(message.partition())
            records.append((message.key(), message.value()) if raw
                           else self.registry.decode(message.value()))  # fmt: skip
        consumer.close()
        assert len(done) == len(partitions), f"could not read {topic} to its end"
        return records

    def produce(self, topic: str, records: list[tuple[bytes | None, bytes]]) -> None:
        producer = Producer({"bootstrap.servers": self.bootstrap})
        for key, value in records:
            producer.produce(topic, value, key)
        assert producer.flush(30) == 0

    def wait_source_consumed(self) -> None:
        """Until the job's checkpointed offsets reach the end of the source topics."""
        consumer = Consumer({"bootstrap.servers": self.bootstrap, "group.id": SOURCE_GROUP,
                             "enable.auto.commit": False})  # fmt: skip
        partitions = [
            TopicPartition(topic, p)
            for topic in SOURCE_TOPICS.values()
            for p in consumer.list_topics(topic, timeout=10).topics[topic].partitions
        ]
        ends = [consumer.get_watermark_offsets(tp, timeout=10)[1] for tp in partitions]

        def caught_up() -> bool:
            committed = consumer.committed(partitions, timeout=10)
            return all(end == 0 or tp.offset >= end for tp, end in zip(committed, ends))

        try:
            wait(caught_up, "the job to consume the source topics", 90)
        finally:
            consumer.close()
