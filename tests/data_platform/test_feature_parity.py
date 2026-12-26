"""The application features are computed twice: by dbt for gold, which the model is trained on, and
by data_platform/streaming/core.py in the Flink job, whose output it is served. Both see the same
source rows here and must agree bit for bit, for every applicant."""

from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from data_platform import db
from data_platform.generation.schema import SENTINEL_DAYS_EMPLOYED, arrow_schema
from data_platform.ingestion.load import load
from data_platform.ingestion.metrics import run_dbt_tool
from data_platform.manifest import sha256_file, write_manifest
from data_platform.streaming import core
from tests.data_platform.edge_cases import NO_HISTORY, write_edge_landing
from tests.data_platform.servers import servers

# Rows where the two could part ways, beside those of edge_cases.py and the generator's own.
CORNERS = {
    NO_HISTORY + 5: {"ext_source_1": None, "ext_source_3": None},
    NO_HISTORY + 6: {"days_employed": 0, "days_registration": 0.0, "amt_income_total": None},
    # The sum of these three depends on the order of addition.
    NO_HISTORY + 7: {"ext_source_1": 0.1, "ext_source_2": 0.2, "ext_source_3": 0.3},
    NO_HISTORY + 8: {"code_gender": "XNA", "organization_type": "XNA", "amt_goods_price": None,
                     "days_employed": SENTINEL_DAYS_EMPLOYED},  # fmt: skip
    # Nothing but the key and the date: every feature is null.
    NO_HISTORY + 9: {
        column: None
        for column in (
            *core.NUMERIC_COLUMNS["application"],
            *core.TEXT_COLUMNS["application"],
        )
    },
}


def add_corners(landing: Path) -> list[dict]:
    """Rewrite the corner applicants in `landing`; returns its application rows."""
    path = landing / "applications.parquet"
    rows = [row | CORNERS.get(row["sk_id_curr"], {}) for row in pq.read_table(path).to_pylist()]
    pq.write_table(pa.Table.from_pylist(rows, schema=arrow_schema("applications")), path)
    manifest = {"source": "parity", "tables": {}}
    for file in sorted(landing.glob("*.parquet")):
        manifest["tables"][file.stem] = {
            "file": file.name,
            "rows": pq.read_metadata(file).num_rows,
            "sha256": sha256_file(file),
        }
    write_manifest(landing / "manifest.json", manifest)
    return rows


@pytest.fixture(scope="module")
def built(landing, tmp_path_factory) -> Iterator[tuple[dict[int, dict], dict[int, tuple]]]:
    """(source rows, gold's application features) by applicant, on its own pair of servers."""
    out = write_edge_landing(landing, tmp_path_factory.mktemp("parity"))
    rows = {row["sk_id_curr"]: row for row in add_corners(out)}
    for _ in servers(tmp_path_factory.mktemp("parity-dbt")):
        load(str(out), "parity")
        run_dbt_tool("dbt", "run", "--select", "+feat_applicant_credit")
        columns = ", ".join(("sk_id_curr", *core.APPLICATION_FEATURES))
        result = db.clickhouse().query(f"SELECT {columns} FROM gold.feat_applicant_credit")
        yield rows, {row[0]: tuple(row[1:]) for row in result.result_rows}


def streamed(row: dict) -> tuple:
    """A source row as the job handles it: from the change event to the topic record."""
    change = core.parse_change("application", {"op": "r", "after": row, "source": {"lsn": 1}})
    [(_, record)] = core.apply_application(core.MapDict(), change)
    return tuple(record[name] for name in core.APPLICATION_FEATURES)


def test_application_features_equal_gold_for_every_applicant(built, config):
    rows, gold = built
    assert set(rows) == set(gold) and len(rows) == config.rows
    differences = {
        applicant: {
            name: (ours, theirs)
            for name, ours, theirs in zip(
                core.APPLICATION_FEATURES, streamed(row), gold[applicant], strict=True
            )
            if ours != theirs
        }
        for applicant, row in rows.items()
        if streamed(row) != gold[applicant]
    }
    assert differences == {}


def test_the_compared_rows_hold_every_corner_case(built):
    rows, gold = built
    values = rows.values()
    assert any(r["days_employed"] == SENTINEL_DAYS_EMPLOYED for r in values)
    assert any(r["code_gender"] == "XNA" for r in values)
    assert any(r["organization_type"] == "XNA" for r in values)
    assert any(r["amt_income_total"] == 0 for r in values)
    assert any(r["amt_goods_price"] == 0 for r in values)
    scores = [sum(r[name] is not None for name in core.EXT_SOURCES) for r in values]
    assert set(scores) == {0, 1, 2, 3}
    assert gold[NO_HISTORY + 9] == (None,) * len(core.APPLICATION_FEATURES)
