"""Validate the OpenMetadata code against the openmetadata-ingestion package's own schemas.

Runs in the metadata environment: ``cd data_platform/metadata && uv run pytest``.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from metadata.config.common import load_config_file
from metadata.data_quality.api.models import TestSuiteProcessorConfig
from metadata.generated.schema.metadataIngestion.databaseServiceQueryLineagePipeline import (
    DatabaseServiceQueryLineagePipeline,
)
from metadata.generated.schema.metadataIngestion.workflow import (
    OpenMetadataWorkflowConfig,
)
from metadata.ingestion.api.parser import (
    get_connection_class,
    get_service_type,
    get_source_config_class,
    parse_workflow_config_gracefully,
)

from data_platform.contracts import all_contracts
from data_platform.metadata.openmetadata import data_quality, governance

WORKFLOWS = sorted((ROOT / "data_platform/metadata/openmetadata").glob("*.yaml"))
ENV = {
    "OPENMETADATA_HOST_PORT": "http://openmetadata.openmetadata:8585/api",
    "OPENMETADATA_JWT_TOKEN": "not-a-real-token",
    "CLICKHOUSE_HOST": "clickhouse",
    "CLICKHOUSE_PORT": "8123",
    "CLICKHOUSE_USER": "catalog",
    "CLICKHOUSE_PASSWORD": "not-a-real-password",
    "APP_DB_HOST": "app-postgres",
    "APP_DB_PORT": "5432",
    "APP_DB_USER": "catalog",
    "APP_DB_PASSWORD": "not-a-real-password",
    "APP_DB_NAME": "credit",
    "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
    "SCHEMA_REGISTRY_URL": "http://schema-registry:8081",
    "KAFKA_CONNECT_URL": "http://kafka-connect:8083",
    "FLINK_REST_URL": "http://flink-jobmanager:8081",
    "DBT_ARTIFACTS_DIR": "/tmp/artifacts",
    "AIRFLOW_API_URL": "http://airflow-api-server:8080",
    "AIRFLOW_API_USERNAME": "catalog",
    "AIRFLOW_API_PASSWORD": "not-a-real-password",
    "METABASE_URL": "http://metabase:3000",
    "METABASE_ADMIN_EMAIL": "admin@example.com",
    "METABASE_ADMIN_PASSWORD": "not-a-real-password",
    "MLFLOW_TRACKING_URI": "http://mlflow.mlflow:5000",
}


@pytest.fixture(autouse=True)
def environment(monkeypatch):
    for name, value in ENV.items():
        monkeypatch.setenv(name, value)


def check_source_strictly(source: dict) -> None:
    """Validate against the connector-specific classes, not just the workflow's broad unions."""
    if connection := source.get("serviceConnection"):
        kind = connection["config"]["type"]
        get_connection_class(kind, get_service_type(kind)).model_validate(connection["config"])
    options = source["sourceConfig"]["config"]
    # The package's lookup table has no entry for lineage pipelines.
    cls = (
        DatabaseServiceQueryLineagePipeline
        if options["type"] == "DatabaseLineage"
        else get_source_config_class(options["type"])
    )
    cls.model_validate(options)


@pytest.mark.parametrize("path", WORKFLOWS, ids=lambda p: p.stem)
def test_workflow_matches_the_package_schema(path):
    config = load_config_file(path)
    assert "${" not in str(config), "a variable is not covered by the documented environment"
    check_source_strictly(config["source"])
    assert isinstance(parse_workflow_config_gracefully(config), OpenMetadataWorkflowConfig)


@pytest.mark.parametrize("path", WORKFLOWS, ids=lambda p: p.stem)
def test_schema_check_rejects_an_unknown_option(path):
    config = load_config_file(path)
    config["source"]["sourceConfig"]["config"]["notAnOption"] = True
    with pytest.raises(ValueError, match="notAnOption"):
        check_source_strictly(config["source"])


@pytest.mark.parametrize("contract", all_contracts(), ids=lambda c: c["table"])
def test_test_suite_covers_the_contract(contract):
    config = data_quality.workflow_config(contract)
    parse_workflow_config_gracefully(config)
    processor = TestSuiteProcessorConfig.model_validate(config["processor"]["config"])
    cases = processor.testCases
    assert len({case.name for case in cases}) == len(cases)
    required = {c["name"] for c in contract["columns"] if not c.get("nullable", True)}
    checked = {
        case.columnName for case in cases if case.testDefinitionName == "columnValuesToBeNotNull"
    }
    assert checked == required
    assert cases[0].testDefinitionName == "tableColumnToMatchSet"
    assert cases[0].parameterValues[0].value.split(",") == [c["name"] for c in contract["columns"]]


class FakeCatalog:
    def __init__(self, missing: str | None = None) -> None:
        self.missing = missing
        self.created: list = []
        self.owned: list[str] = []
        self.in_domain: list[str] = []
        self.ids: dict = {}
        self.edges: list[tuple[str, str]] = []

    def create_or_update(self, data):
        self.created.append(data)
        return SimpleNamespace(id=uuid4())

    def get_by_name(self, entity, fqn, fields=None):
        if fqn == self.missing:
            return None
        table_id = self.ids.setdefault(fqn, uuid4())
        return SimpleNamespace(id=table_id, fqn=fqn)

    def add_lineage(self, data):
        names = {table_id: fqn for fqn, table_id in self.ids.items()}
        edge = data.edge
        self.edges.append((names[edge.fromEntity.id.root], names[edge.toEntity.id.root]))

    def patch_owner(self, entity, source, owners, force):
        self.owned.append(source.fqn)

    def patch_domain(self, entity, source, domains):
        self.in_domain.append(source.fqn)


def test_governance_assigns_every_contracted_table_and_defines_metrics():
    catalog = FakeCatalog()
    governance.apply(catalog)
    tables = [governance.table_fqn(c) for c in all_contracts()]
    served = [governance.serving_fqn(name) for name in governance.SERVED]
    assert catalog.owned == catalog.in_domain == tables + served
    assert "credit_warehouse.default.gold.feat_applicant_credit" in tables
    assert catalog.edges == [
        (
            "credit_warehouse.default.gold.metric_daily",
            "credit_app_db.credit.serving.metric_daily",
        ),
    ]
    terms = {
        r.name.root for r in catalog.created if type(r).__name__ == "CreateGlossaryTermRequest"
    }
    assert {"default_rate", "application_count", "late_payment_rate"} <= terms


def test_governance_reports_tables_that_are_not_catalogued():
    missing = "credit_warehouse.default.gold.dim_date"
    with pytest.raises(RuntimeError, match="dim_date"):
        governance.apply(FakeCatalog(missing))


def test_stream_lineage_links_source_topics_to_stream_tables():
    catalog = FakeCatalog()
    governance.apply_stream_lineage(catalog)
    edges = set(catalog.edges)
    assert (
        'credit_kafka."homecredit.record.bureau"',
        'credit_kafka."credit.bureau-merged"',
    ) in edges
    assert (
        'credit_kafka."credit.bureau-merged"',
        "credit_warehouse.default.stream.bureau_merged",
    ) in edges
    assert (
        'credit_kafka."credit.bureau-features"',
        "credit_warehouse.default.stream.bureau_features",
    ) in edges
    assert (
        'credit_kafka."homecredit.record.application"',
        'credit_kafka."credit.application-features"',
    ) in edges
    assert (
        'credit_kafka."credit.application-features"',
        "credit_warehouse.default.stream.application_features",
    ) in edges
    assert len(edges) == 8


def test_stream_lineage_reports_a_missing_topic():
    missing = 'credit_kafka."credit.bureau-merged"'
    with pytest.raises(RuntimeError, match="bureau-merged"):
        governance.apply_stream_lineage(FakeCatalog(missing))
