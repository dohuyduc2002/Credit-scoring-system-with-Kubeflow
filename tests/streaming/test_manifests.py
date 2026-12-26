"""The streaming manifests against the operators' CRD schemas, and the names they share."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from data_platform.generation.config import GeneratorConfig
from data_platform.streaming import source
from data_platform.streaming.topics import (
    ALERTS_TOPIC,
    APPLICATION_FEATURES_TOPIC,
    DLQ_TOPIC,
    FEATURES_TOPIC,
    MERGED_TOPIC,
    SOURCE_TOPICS,
)

ROOT = Path(__file__).resolve().parents[2]
STREAMING = ROOT / "infra/kubernetes/streaming"
SCHEMAS = Path(__file__).parent / "crd_schemas"


def objects() -> list[dict]:
    return [d for path in STREAMING.glob("*.yaml") if path.name != "kustomization.yaml"
            for d in yaml.safe_load_all(path.read_text()) if d]  # fmt: skip


def named(kind: str) -> dict[str, dict]:
    return {o["metadata"]["name"]: o for o in objects() if o["kind"] == kind}


def test_manifests_validate_strictly():
    kustomize, kubeconform = shutil.which("kustomize"), shutil.which("kubeconform")
    if not kustomize or not kubeconform:
        pytest.skip("kustomize and kubeconform must be on PATH")
    rendered = subprocess.run([kustomize, "build", STREAMING], capture_output=True, text=True,
                              check=True).stdout  # fmt: skip
    documents = "\n".join("---\n" + json.dumps(d) for d in yaml.safe_load_all(rendered))
    done = subprocess.run(
        [kubeconform, "-strict", "-summary", "-schema-location", "default",
         "-schema-location", f"{SCHEMAS}/{{{{.ResourceKind}}}}_{{{{.ResourceAPIVersion}}}}.json"],
        input=documents, capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert done.returncode == 0, done.stdout + done.stderr
    assert "Invalid: 0, Errors: 0, Skipped: 0" in done.stdout


def test_every_topic_the_code_uses_is_declared():
    declared = {t["spec"]["topicName"]: t["spec"] for t in named("KafkaTopic").values()}
    used = {*SOURCE_TOPICS.values(), APPLICATION_FEATURES_TOPIC, MERGED_TOPIC, FEATURES_TOPIC,
            ALERTS_TOPIC, DLQ_TOPIC}  # fmt: skip
    assert used <= set(declared)
    assert set(SOURCE_TOPICS) == set(source.SOURCE_TABLES)
    # Compaction keeps the last change of every row, so the job can be rebuilt from them.
    for table in ("application", "bureau", "bureau_balance"):
        assert declared[f"homecredit.record.{table}"]["config"]["cleanup.policy"] == "compact"
    # ... and the last features of every applicant, from which the online store can be refilled.
    for topic in (APPLICATION_FEATURES_TOPIC, FEATURES_TOPIC):
        assert declared[topic]["config"]["cleanup.policy"] == "compact"


def test_every_client_namespace_reaches_the_brokers_and_the_registry():
    clients = {"kafka", "flink", "data-platform", "credit-agents"}

    def names(peers):
        return {p["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]
                for p in peers}  # fmt: skip

    listener = named("Kafka")["credit-kafka"]["spec"]["kafka"]["listeners"][0]
    assert names(listener["networkPolicyPeers"]) == clients
    registry = named("NetworkPolicy")["schema-registry"]["spec"]["ingress"][0]
    assert names(registry["from"]) == clients
    writer = named("Deployment")["feature-writer"]
    assert writer["metadata"]["namespace"] == "data-platform"
    labels = writer["spec"]["template"]["metadata"]["labels"]
    assert labels["app.kubernetes.io/name"] == "feature-writer"


def test_the_airflow_catalogue_reaches_the_two_rest_apis():
    policies = named("NetworkPolicy")
    for name, port in (("connect-rest-from-airflow", 8083), ("flink-jobs", 8081)):
        rule = policies[name]["spec"]["ingress"][-1]
        assert rule["from"][0]["podSelector"]["matchLabels"] == {"tier": "airflow"}
        assert [p["port"] for p in rule["ports"]] == [port]


def test_the_connector_captures_what_the_source_ddl_publishes():
    config = named("KafkaConnector")["loan-system-source"]["spec"]["config"]
    captured = config["table.include.list"].split(",")
    assert captured == [f"record.{table}" for table in source.SOURCE_TABLES]
    assert config["publication.name"] == source.PUBLICATION
    assert all(table in source.ddl() for table in captured)
    assert config["tombstones.on.delete"] is False


def test_no_secret_value_is_written_in_a_manifest():
    for connector in named("KafkaConnector").values():
        for key, value in connector["spec"]["config"].items():
            if key.split(".")[-1] in ("user", "password", "username"):
                assert str(value).startswith("${env:"), key
    for obj in objects():
        assert obj["kind"] != "Secret"


def test_the_flink_job_upgrades_from_savepoints_and_checkpoints_exactly_once():
    spec = named("FlinkDeployment")["bureau-merge"]["spec"]
    config = spec["flinkConfiguration"]
    assert spec["job"]["upgradeMode"] == "savepoint"
    assert config["execution.checkpointing.mode"] == "EXACTLY_ONCE"
    for key in ("execution.checkpointing.dir", "execution.checkpointing.savepoint-dir",
                "high-availability.storageDir"):  # fmt: skip
        assert config[key].startswith("s3://"), key


def test_versions_match_versions_yaml():
    pins = yaml.safe_load((ROOT / "versions.yaml").read_text())["streaming"]
    flink = (ROOT / "infra/docker/flink.Dockerfile").read_text()
    connect = (ROOT / "infra/docker/kafka-connect.Dockerfile").read_text()
    assert f"FROM apache/flink:{pins['flink']}-" in flink
    assert f"flink-sql-connector-kafka-{pins['flink_connector_kafka']}.jar" in flink
    assert f"/{pins['debezium']}/debezium-connector-postgres" in connect
    assert f"/v{pins['clickhouse_kafka_connect']}/" in connect
    assert f"strimzi/kafka:{pins['strimzi']}-kafka-" in connect
    job = (ROOT / "data_platform/streaming/flink/pyproject.toml").read_text()
    assert f'"apache-flink=={pins["flink"]}"' in job
    deployment = named("FlinkDeployment")["bureau-merge"]["spec"]
    assert deployment["flinkVersion"] == "v" + "_".join(pins["flink"].split(".")[:2])


def test_the_seeded_history_is_deterministic_and_unique_by_primary_key():
    config = GeneratorConfig(rows=40, seed=3, shards=2, duplicate_rate=0.2, late_rate=0.2)
    first, late = source.history(config)
    again, _ = source.history(config)
    for table, frame in first.items():
        assert not frame.duplicated(list(source.PRIMARY_KEYS[table])).any()
        assert frame.equals(again[table])
    assert len(late["bureau"]) > 0
