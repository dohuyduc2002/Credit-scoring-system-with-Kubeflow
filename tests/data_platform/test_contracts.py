import yaml

from data_platform.contracts import (
    CONTRACT_DIR,
    FEATURE_CONTRACT,
    all_contracts,
    load_contract,
)
from data_platform.contracts.validate import CLICKHOUSE_TYPES
from data_platform.db import SQL_DIR
from data_platform.ingestion.metrics import DBT_DIR

NUMERIC_AND_CATEGORICAL = (33, 10)  # platform contract


def test_feature_contract_matches_the_platform_contract():
    columns = load_contract(FEATURE_CONTRACT)["columns"]
    assert [c["name"] for c in columns[:4]] == [
        "sk_id_curr", "event_timestamp", "created_at", "target"
    ]  # fmt: skip
    roles = [c["role"] for c in columns[4:]]
    assert (
        roles
        == ["numeric"] * NUMERIC_AND_CATEGORICAL[0]
        + ["categorical"] * NUMERIC_AND_CATEGORICAL[1]
    )


def test_every_gold_dbt_model_declares_exactly_its_contract():
    models = yaml.safe_load((DBT_DIR / "models/gold/_gold.yml").read_text())["models"]
    declared = {
        f"gold.{m['name']}": [(c["name"], c["data_type"]) for c in m["columns"]]
        for m in models
    }

    def clickhouse_type(column: dict) -> str:
        kind = CLICKHOUSE_TYPES[column["type"]]
        return f"Nullable({kind})" if column["nullable"] else kind

    contracts = {
        c["table"]: [(col["name"], clickhouse_type(col)) for col in c["columns"]]
        for c in all_contracts()
        if c["table"] != "gold.metric_daily"  # written by publish-metrics, not dbt
    }
    assert declared == contracts
    assert {p.stem for p in (DBT_DIR / "models/gold").glob("*.sql")} == {
        t.removeprefix("gold.") for t in contracts
    }
    assert len(list(CONTRACT_DIR.glob("*.yml"))) == len(contracts) + 1


def test_serving_ddl_follows_the_metric_contract():
    ddl = (SQL_DIR / "app_db" / "003_serving.sql").read_text()
    body = ddl.split("serving.metric_daily (")[1].split(");")[0]
    lines = [line.strip().rstrip(",").split() for line in body.strip().splitlines()]
    columns = [line for line in lines if line[0] != "PRIMARY"]
    expected = load_contract(CONTRACT_DIR / "gold_metric_daily.yml")["columns"]
    assert [c[0] for c in columns] == [c["name"] for c in expected]
    for column, spec in zip(columns, expected, strict=True):
        assert " ".join(column[1:]).startswith(spec["type"]), column
        assert ("NOT NULL" in " ".join(column)) == (not spec["nullable"]), column
