"""Ownership, domain, glossary and the lineage no connector derives, as code.

``python -m data_platform.metadata.openmetadata.governance apply`` (idempotent). Which tables are
governed comes from data_platform/contracts; glossary terms come from the dbt metric definitions.
"""

from __future__ import annotations

import argparse
import os
from typing import Any

import yaml
from metadata.generated.schema.api.data.createGlossary import CreateGlossaryRequest
from metadata.generated.schema.api.data.createGlossaryTerm import CreateGlossaryTermRequest
from metadata.generated.schema.api.domains.createDomain import CreateDomainRequest
from metadata.generated.schema.api.lineage.addLineage import AddLineageRequest
from metadata.generated.schema.api.teams.createTeam import CreateTeamRequest
from metadata.generated.schema.entity.data.table import Table
from metadata.generated.schema.entity.data.topic import Topic
from metadata.generated.schema.entity.services.connections.metadata.openMetadataConnection import (
    OpenMetadataConnection,
)
from metadata.generated.schema.type.entityLineage import EntitiesEdge
from metadata.generated.schema.type.entityReference import EntityReference
from metadata.generated.schema.type.entityReferenceList import EntityReferenceList
from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.utils.fqn import quote_name

from data_platform.contracts import CONTRACT_DIR, all_contracts

SERVICE = "credit_warehouse"
APP_SERVICE = "credit_app_db"
# gold tables that publish_serving copies to the application database.
SERVED = ("gold.metric_daily",)
KAFKA_SERVICE = "credit_kafka"
# Written by the Flink job (topic to topic), then by the sink connector and the feature writer.
JOB_EDGES = {
    ("homecredit.record.bureau", "homecredit.record.bureau_balance"): (
        "credit.bureau-merged",
        "credit.bureau-features",
    ),
    ("homecredit.record.application",): ("credit.application-features",),
}
SINKS = {
    "credit.application-features": "stream.application_features",
    "credit.bureau-merged": "stream.bureau_merged",
    "credit.bureau-features": "stream.bureau_features",
}
OWNER_TEAM = "data-platform"
DOMAIN = "CreditRisk"
GLOSSARY = "CreditRiskMetrics"
DBT_MODELS = CONTRACT_DIR.parent / "dbt/models"


def table_fqn(contract: dict[str, Any]) -> str:
    # The ClickHouse connector files every ClickHouse database as a schema of "default".
    return f"{SERVICE}.default.{contract['table']}"


def serving_fqn(gold_table: str) -> str:
    database = os.environ.get("APP_DB_NAME", "credit")
    return f"{APP_SERVICE}.{database}.serving.{gold_table.split('.')[1]}"


def metrics() -> list[dict[str, str]]:
    """Every metric declared in the dbt semantic layer."""
    found = []
    for path in sorted(DBT_MODELS.rglob("*.yml")):
        document = yaml.safe_load(path.read_text()) or {}
        for model in document.get("models", []):
            found += model.get("metrics", [])
        found += document.get("metrics", [])
    return found


def requests() -> list[Any]:
    """Create-requests in dependency order; the server upserts them by name."""
    return [
        CreateTeamRequest(name=OWNER_TEAM, displayName="Data platform", teamType="Group"),
        CreateDomainRequest(
            name=DOMAIN,
            displayName="Credit risk",
            domainType="Source-aligned",
            description="Credit applications, repayment history and underwriting features.",
        ),
        CreateGlossaryRequest(
            name=GLOSSARY,
            displayName="Credit risk metrics",
            description="Business definitions, taken from the dbt semantic layer.",
        ),
        *(
            CreateGlossaryTermRequest(
                glossary=GLOSSARY,
                name=metric["name"],
                displayName=metric.get("label", metric["name"]),
                description=metric["description"],
            )
            for metric in metrics()
        ),
    ]


def apply(client: OpenMetadata) -> None:
    team, domain, *_ = [client.create_or_update(data=request) for request in requests()]
    owners = EntityReferenceList(root=[EntityReference(id=team.id, type="team")])
    domains = EntityReferenceList(root=[EntityReference(id=domain.id, type="domain")])
    fields = ["owners", "domains"]
    served = {f"{SERVICE}.default.{name}": serving_fqn(name) for name in SERVED}
    ids: dict[str, Any] = {}
    missing = []
    for fqn in [table_fqn(c) for c in all_contracts()] + list(served.values()):
        table = client.get_by_name(entity=Table, fqn=fqn, fields=fields)
        if table is None:
            missing.append(fqn)
            continue
        ids[fqn] = table.id
        client.patch_owner(entity=Table, source=table, owners=owners, force=True)
        table = client.get_by_name(entity=Table, fqn=fqn, fields=fields)
        client.patch_domain(entity=Table, source=table, domains=domains)
    if missing:
        raise RuntimeError(f"contracted tables are not catalogued yet: {', '.join(missing)}")
    # The copy is made by Python, so no query log records this lineage.
    for source, target in served.items():
        edge = EntitiesEdge(
            fromEntity=EntityReference(id=ids[source], type="table"),
            toEntity=EntityReference(id=ids[target], type="table"),
        )
        client.add_lineage(data=AddLineageRequest(edge=edge))


def _reference(client: OpenMetadata, entity: type, fqn: str) -> EntityReference:
    found = client.get_by_name(entity=entity, fqn=fqn)
    if found is None:
        raise RuntimeError(f"not catalogued yet: {fqn}")
    return EntityReference(id=found.id, type=entity.__name__.lower())


def apply_stream_lineage(client: OpenMetadata) -> None:
    """Link source topics to the job's output topics, and those to the stream tables."""

    def topic(name: str) -> EntityReference:
        return _reference(client, Topic, f"{KAFKA_SERVICE}.{quote_name(name)}")

    edges = [
        (topic(source), topic(target))
        for sources, targets in JOB_EDGES.items()
        for source in sources
        for target in targets
    ]
    edges += [
        (topic(name), _reference(client, Table, f"{SERVICE}.default.{table}"))
        for name, table in SINKS.items()
    ]
    for source, target in edges:
        edge = EntitiesEdge(fromEntity=source, toEntity=target)
        client.add_lineage(data=AddLineageRequest(edge=edge))


def connect() -> OpenMetadata:
    return OpenMetadata(
        OpenMetadataConnection(
            hostPort=os.environ["OPENMETADATA_HOST_PORT"],
            authProvider="openmetadata",
            securityConfig={"jwtToken": os.environ["OPENMETADATA_JWT_TOKEN"]},
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("apply", "stream-lineage"))
    command = parser.parse_args().command
    (apply if command == "apply" else apply_stream_lineage)(connect())


if __name__ == "__main__":
    main()
