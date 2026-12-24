import yaml

from data_platform.contracts import (
    CONTRACT_DIR,
    FEATURE_CONTRACT,
    all_contracts,
    load_contract,
)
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
        f"gold.{m['name']}": [
            (
                c["name"],
                c["data_type"],
                {"type": "not_null"} not in c.get("constraints", []),
            )
            for c in m["columns"]
        ]
        for m in models
    }
    contracts = {
        c["table"]: [
            (col["name"], col["type"], col["nullable"]) for col in c["columns"]
        ]
        for c in all_contracts()
        if c["table"] != "gold.metric_daily"  # written by publish-metrics, not dbt
    }
    assert declared == contracts
    assert {p.stem for p in (DBT_DIR / "models/gold").glob("*.sql")} == {
        t.removeprefix("gold.") for t in contracts
    }
    assert len(list(CONTRACT_DIR.glob("*.yml"))) == len(contracts) + 1
