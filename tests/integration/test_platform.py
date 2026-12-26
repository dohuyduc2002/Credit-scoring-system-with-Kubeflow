"""generation -> warehouse -> model -> features through the stream -> KServe scoring -> stream update ->
agent review."""

import json
import threading
import uuid
from datetime import UTC, datetime
from pathlib import Path

import httpx
import psycopg
import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from conftest import KEYS, PROMPTS, TOKEN, free_port
from fake_agent import PATH, Agent, agent_app

from ai_platform.agents.mcp_call import call_tools
from ai_platform.agents.review.store import review_id
from ai_platform.features import names, online
from ai_platform.ml.contract import load_contract
from data_platform.streaming import topics
from data_platform.streaming.codec import Registry
from tests.streaming import registry as schema_registry

ROOT = Path(__file__).resolve().parents[2]
SCORE = str(ROOT / "tests/integration/score.py")
CONTRACT = load_contract()
# The two feature topics: (schema, the features of one record).
FEEDS = {
    topics.APPLICATION_FEATURES_TOPIC: ("application_features", names.APPLICATION_FEATURES),
    topics.FEATURES_TOPIC: ("bureau_features", names.BUREAU_FEATURES),
}
PROTECTED = {"code_gender", "name_family_status"}
ANALYST = {"alice": "analyst-token-alice-0123456789"}
API = httpx.Client(trust_env=False, timeout=30)


def score(platform, **request) -> dict:
    """The champion's probabilities computed directly, outside the serving path."""
    return json.loads(platform.run("ML", SCORE, stdin=json.dumps(request)))


def predict(platform, applicant: int) -> httpx.Response:
    body = {"instances": [{"sk_id_curr": applicant}]}
    url = f"{platform.urls['transformer']}/v1/models/credit-scorer:predict"
    return API.post(url, json=body)


def prediction(platform, applicant: int) -> dict:
    response = predict(platform, applicant)
    assert response.status_code == 200, response.text
    [item] = response.json()["predictions"]
    return item


def features(platform, applicant: int) -> dict | None:
    """What the online store holds, read as the transformer and the agents' tool read it."""
    response = API.post(
        f"{platform.urls['feast-server']}/get-online-features", json=online.request_body(applicant)
    )
    response.raise_for_status()
    zero = {c.name for c in CONTRACT.columns if not c.nullable}
    found = online.assemble(response.json(), CONTRACT.numeric, zero)
    return found and {
        "sk_id_curr": applicant,
        "event_timestamp": found.event_timestamp,
        "features": found.values,
    }


class Stream:
    """The broker and schema registry that feed the feature writer and the review worker."""

    def __init__(self, platform, bootstrap: str) -> None:
        self.platform, self.bootstrap = platform, bootstrap
        self.server = schema_registry.serve(0)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.registry = Registry(self.url)
        self.sent = dict.fromkeys(FEEDS, 0)
        admin = AdminClient({"bootstrap.servers": bootstrap})
        wanted = [NewTopic(t, 1, 1) for t in (*FEEDS, topics.ALERTS_TOPIC, topics.DLQ_TOPIC)]
        for future in admin.create_topics(wanted).values():
            future.result(20)
        self.producer = Producer({"bootstrap.servers": bootstrap})

    def send(self, topic: str, schema: str, key: int, record: dict) -> None:
        self.producer.produce(topic, self.registry.encode(topic, schema, record), str(key).encode())
        assert self.producer.flush(20) == 0

    def features(self, topic: str, applicant: int, lsn: int, values: dict) -> None:
        """A record as the Flink job publishes it."""
        schema, wanted = FEEDS[topic]
        record = {"sk_id_curr": applicant, "event_timestamp": datetime.now(UTC), "source_lsn": lsn}
        self.sent[topic] += 1
        self.send(topic, schema, applicant, record | {name: values[name] for name in wanted})

    def start_writer(self) -> None:
        platform = self.platform
        platform.start("writer", "STREAMING", "-m", "data_platform.streaming.writer",
                       KAFKA_BOOTSTRAP_SERVERS=self.bootstrap, SCHEMA_REGISTRY_URL=self.url,
                       FEAST_SERVER_URL=platform.urls["feast-push"],
                       HEARTBEAT_FILE=str(platform.directory / "writer.alive"))  # fmt: skip

    def writer_caught_up(self) -> bool:
        consumer = Consumer({"bootstrap.servers": self.bootstrap, "group.id": "feature-writer"})
        try:
            partitions = [TopicPartition(topic, 0) for topic in FEEDS]
            committed = consumer.committed(partitions, timeout=10)
            return all(p.offset == self.sent[p.topic] or not self.sent[p.topic] for p in committed)
        finally:
            consumer.close()


def check_online_path(platform, stream: Stream) -> int:
    """Gold's applications and bureau features arrive through the stream; then the online features equal
    gold and the InferenceService's probabilities equal the pipeline on the snapshot rows."""
    client = platform.clickhouse()
    # Labelled and unlabelled applicants, with and without bureau history.
    sample = [
        row[0]
        for where in ("target = 0", "target = 1", "target IS NULL", "bureau_loan_count = 0",
                      "bureau_overdue_sum = 0 AND bureau_loan_count > 1", "occupation_type IS NULL")
        for row in client.query(
            f"SELECT sk_id_curr FROM gold.feat_applicant_credit WHERE {where} ORDER BY sk_id_curr LIMIT 2"
        ).result_rows
    ]  # fmt: skip
    sample = list(dict.fromkeys(sample))
    gold = {}
    for applicant in sample:
        result = client.query(
            f"SELECT {', '.join(CONTRACT.features)} FROM gold.feat_applicant_credit "
            f"WHERE sk_id_curr = {applicant}"
        )
        gold[applicant] = dict(zip(CONTRACT.features, result.result_rows[0], strict=True))
    # The loan history is materialized, but without its application an applicant is unknown.
    assert features(platform, sample[0]) is None
    assert predict(platform, sample[0]).status_code == 400

    stream.start_writer()
    for applicant in sample:
        stream.features(topics.APPLICATION_FEATURES_TOPIC, applicant, 1, gold[applicant])
        # The Flink job publishes nothing for an applicant without a bureau record.
        if gold[applicant]["bureau_loan_count"]:
            stream.features(topics.FEATURES_TOPIC, applicant, 1, gold[applicant])
    platform.wait(stream.writer_caught_up, "the writer to deliver the features", 90)

    direct = score(platform, snapshot=str(platform.snapshot), ids=sample)["probabilities"]
    for applicant, expected in zip(sample, direct, strict=True):
        assert features(platform, applicant)["features"] == gold[applicant], applicant
        item = prediction(platform, applicant)
        assert item["probability_default"] == pytest.approx(expected, abs=1e-12)
    return client.query(
        "SELECT sk_id_curr FROM gold.feat_applicant_credit "
        "WHERE bureau_overdue_sum = 0 AND bureau_loan_count > 1 ORDER BY sk_id_curr LIMIT 1"
    ).result_rows[0][0]


def logged(platform, request_id: str) -> tuple:
    """The prediction log row, written after the answer."""
    with psycopg.connect(platform.postgres(), autocommit=True) as connection:
        query = "SELECT probability, features FROM ops.prediction_log WHERE request_id = %s"
        return platform.wait(
            lambda: connection.execute(query, (request_id,)).fetchone(), "the prediction log row"
        )


def check_stream_path(platform, stream: Stream, applicant: int) -> dict:
    """A newer bureau record changes features and score; an older lsn does not."""
    before = features(platform, applicant)
    changed = {name: before["features"][name] for name in names.BUREAU_FEATURES}
    changed |= {"bureau_overdue_sum": 250_000.0, "bureau_debt_sum": 900_000.0, "bureau_active_count": 9.0}
    stream.features(topics.FEATURES_TOPIC, applicant, 200, changed)
    after = platform.wait(
        lambda: (
            (served := features(platform, applicant))["features"]["bureau_overdue_sum"] == 250_000.0
            and served
        ),
        "the pushed values",
    )
    assert after["features"] == before["features"] | changed
    assert after["event_timestamp"] == before["event_timestamp"]  # the application did not change

    stream.features(topics.FEATURES_TOPIC, applicant, 100, changed | {"bureau_overdue_sum": 1.0})
    platform.wait(stream.writer_caught_up, "the writer to consume the old record")
    assert features(platform, applicant) == after

    item = prediction(platform, applicant)
    expected = score(platform, rows=[after["features"]])["probabilities"][0]
    assert item["probability_default"] == pytest.approx(expected, abs=1e-12)
    assert logged(platform, item["request_id"]) == (item["probability_default"], after["features"])
    return after


@pytest.fixture
def servers(platform):
    """RAG ingest and both MCP servers, logged in with the read-only role."""
    platform.run("AGENTS", "-m", "ai_platform.agents.rag", "ingest")
    with psycopg.connect(platform.postgres(), autocommit=True) as connection:
        for script, role, login in (
            ("rag/reader_role.sql", "credit_agents_reader", "mcp_login"),
            ("review/writer_role.sql", "credit_agents_reviewer", "review_login"),
        ):
            connection.execute((ROOT / "ai_platform/agents" / script).read_text())
            connection.execute(f"CREATE ROLE {login} LOGIN IN ROLE {role}")
    urls = {}
    for name, module in (("credit-mcp", "credit_mcp"), ("insights-mcp", "insights_mcp")):
        port = free_port()
        urls[name] = f"http://127.0.0.1:{port}"
        platform.start(name, "AGENTS", "-m", f"ai_platform.agents.{module}", health=f"{urls[name]}/readyz",
                       PORT=str(port), MCP_AUTH_TOKEN=TOKEN, APP_DB_USER="mcp_login",
                       SCORER_URL=platform.urls["transformer"],
                       FEAST_SERVER_URL=platform.urls["feast-server"])  # fmt: skip
    return urls


def check_review(platform, stream: Stream, gateway, served: dict) -> None:
    """A risk alert becomes a stored review grounded in the scorer and the corpus; an analyst decides."""
    applicant = served["sk_id_curr"]
    review_env = {
        "APP_DB_USER": "review_login",
        "EVIDENCE_MCP_URL": gateway.mcp("credit"),
        "GATEWAY_API_KEY": gateway.keys["REVIEW_SERVICE"],
        "AGENT_A2A_URL": platform.urls["kagent"],
        "PROMPTS_DIR": str(PROMPTS),
        "LLM_MODEL_REVISION": "scripted",
    }
    port = free_port()
    platform.start("worker", "AGENTS", "-m", "ai_platform.agents.review.worker", PORT=str(port),
                   KAFKA_BOOTSTRAP_SERVERS=stream.bootstrap, SCHEMA_REGISTRY_URL=stream.url,
                   **review_env)  # fmt: skip
    alert_id = str(uuid.uuid4())
    stream.send(topics.ALERTS_TOPIC, "risk_alert", applicant, {
        "alert_id": alert_id, "sk_id_curr": applicant, "rule": "new_overdue",
        "observed_value": served["features"]["bureau_overdue_sum"], "threshold": 0.0,
        "event_timestamp": datetime.now(UTC),
    })  # fmt: skip

    port = free_port()
    url = f"http://127.0.0.1:{port}"
    platform.start("review-api", "AGENTS", "-m", "ai_platform.agents.review.api", health=f"{url}/readyz",
                   PORT=str(port), REVIEW_ANALYST_TOKENS=json.dumps(ANALYST), **review_env)  # fmt: skip
    auth = {"Authorization": f"Bearer {ANALYST['alice']}"}
    path = f"{url}/v1/reviews/{review_id('alert', alert_id)}"
    row = platform.wait(
        lambda: (
            (r := API.get(path, headers=auth)).status_code == 200
            and r.json()["status"] != "pending"
            and r.json()
        ),
        "the review",
        90,
    )
    assert row["status"] == "complete", row["status_reasons"]
    evidence, report = row["evidence"], row["report"]
    visible = {k: v for k, v in served["features"].items() if k not in PROTECTED}
    assert evidence["features"]["features"] == visible
    assert evidence["stale"] is False
    current = prediction(platform, applicant)
    for key in ("probability_default", "decision", "model_version"):
        assert evidence["score"][key] == current[key]
    assert row["probability_default"] == current["probability_default"]
    with psycopg.connect(platform.postgres()) as connection:
        corpus = {
            chunk_id: (title, content)
            for chunk_id, title, content in connection.execute(
                "SELECT chunk_id, title, content FROM rag.document_chunks"
            ).fetchall()
        }
    assert logged(platform, evidence["score"]["request_id"]) == (
        current["probability_default"],
        served["features"],
    )
    assert evidence["passages"] and report["citations"]
    for passage in evidence["passages"]:
        assert corpus[passage["chunk_id"]] == (passage["title"], passage["content"])
    for citation in report["citations"]:
        assert corpus[citation["chunk_id"]][0] == citation["title"]

    decided = API.post(f"{path}/decision", json={"decision": "decline"}, headers=auth)
    decided.raise_for_status()
    stored = API.get(path, headers=auth).json()
    assert (stored["final_decision"], stored["decided_by"]) == ("decline", "alice")


def check_insights(platform, gateway) -> None:
    """The monitoring tools read what the warehouse published and what the drift job found."""
    window = ("--window-start", "2020-01-01", "--window-end", "2100-01-01")
    drift = json.loads(
        platform.run("ML", "-m", "ai_platform.ml.monitoring", *window, "--min-rows", "5").splitlines()[-1]
    )
    assert drift["rows"] >= 5 and drift["report_id"]
    key = gateway.keys["MONITORING_SPECIALIST"]
    report, metric = call_tools(gateway.mcp("insights"), key, [
        ("drift_detection", {}),
        ("metric_lookup", {"metric_name": "application_count"}),
    ])  # fmt: skip
    assert "error" not in report and "error" not in metric, (report, metric)
    text = json.dumps(report)
    assert all(name in text for name in drift["drifted_features"])
    published = platform.clickhouse().query(
        "SELECT metric_date, metric_value FROM gold.metric_daily WHERE metric_name = 'application_count' "
        "AND dimension_name = 'all' ORDER BY metric_date DESC LIMIT 1"
    ).result_rows[0]  # fmt: skip
    assert str(published[0]) in json.dumps(metric) and str(published[1]) in json.dumps(metric)


def check_gateway_metrics(gateway) -> None:
    text = httpx.get(f"{gateway.stats_url}/metrics", trust_env=False).text
    requests = [line for line in text.splitlines() if line.startswith("agentgateway_requests_total")]
    for agent, route in (
        ("review-service", "credit-mcp"),
        ("risk-analyst", "credit-mcp"),
        ("policy-specialist", "credit-mcp"),
        ("credit-coordinator", "llm"),
        ("monitoring-specialist", "insights-mcp"),
    ):
        assert any(f'agent="{agent}"' in line and route in line for line in requests), (agent, requests)


def test_platform_chain(platform, broker, start_gateway, run_server, monkeypatch):  # noqa: F811
    stream = Stream(platform, broker)
    applicant = check_online_path(platform, stream)
    served = check_stream_path(platform, stream, applicant)
    gateway = start_gateway()
    for name, key in KEYS.items():
        monkeypatch.setenv(f"AGW_KEY_{name}", key)
    platform.urls["kagent"] = run_server(agent_app(Agent(gateway.url, PROMPTS))) + PATH
    check_review(platform, stream, gateway, served)
    check_insights(platform, gateway)
    check_gateway_metrics(gateway)
    stream.server.shutdown()
    stream.server.server_close()
