"""Turn the real Kaggle Home Credit CSVs into the landing layout.

Column names are lower-cased. Kaggle has no absolute dates, so `application_date` is
SYNTHETIC: a hash of sk_id_curr spread over 2023-01-01..2025-12-31. It gives the pipeline a
stable timeline for point-in-time joins and splits, not a real chronology.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from data_platform.generation.schema import arrow_schema, synthetic_application_date
from data_platform.manifest import sha256_file, write_manifest

FILES = {
    "applications": ("application_train.csv", "application_test.csv"),
    "bureau": ("bureau.csv",),
    "bureau_balance": ("bureau_balance.csv",),
    "previous_applications": ("previous_application.csv",),
    "pos_cash_balance": ("POS_CASH_balance.csv",),
    "installments_payments": ("installments_payments.csv",),
    "credit_card_balance": ("credit_card_balance.csv",),
}


def _batches(path: Path, table: str) -> Iterator[pa.Table]:
    with path.open(encoding="utf-8") as handle:
        header = handle.readline().strip().split(",")
    schema = arrow_schema(table)
    # Kaggle writes some integers as "1.0": read numbers as float64, then cast.
    types = {
        name: pa.float64()
        if pa.types.is_integer(schema.field(name.lower()).type)
        else schema.field(name.lower()).type
        for name in header
        if name.lower() in schema.names
    }
    options = pacsv.ConvertOptions(column_types=types, strings_can_be_null=True)
    with pacsv.open_csv(path, convert_options=options) as reader:
        for batch in reader:
            data = pa.Table.from_batches([batch])
            data = data.rename_columns([name.lower() for name in data.column_names])
            # application_test.csv has no TARGET; application_date never exists.
            if table == "applications":
                if "target" not in data.column_names:
                    data = data.append_column("target", pa.nulls(data.num_rows, pa.int64()))
                ids = pc.cast(data["sk_id_curr"], pa.int64()).to_pylist()
                dates = [synthetic_application_date(i) for i in ids]
                data = data.append_column("application_date", pa.array(dates, pa.date32()))
            missing = set(schema.names) - set(data.column_names)
            extra = set(data.column_names) - set(schema.names)
            if missing or extra:
                raise ValueError(f"{path.name}: missing {sorted(missing)}, extra {sorted(extra)}")
            yield data.select(schema.names).cast(schema)


def prepare_kaggle(source: Path, out: Path) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    tables = {}
    for table, names in FILES.items():
        path = out / f"{table}.parquet"
        rows = 0
        with pq.ParquetWriter(path, arrow_schema(table), compression="zstd") as writer:
            for name in names:
                for data in _batches(source / name, table):
                    writer.write_table(data)
                    rows += data.num_rows
        tables[table] = {"file": path.name, "rows": rows, "sha256": sha256_file(path)}
    manifest = {
        "source": "kaggle-home-credit-default-risk",
        "application_date": "synthetic: derived from sk_id_curr",
        "tables": tables,
    }
    write_manifest(out / "manifest.json", manifest)
    return manifest
