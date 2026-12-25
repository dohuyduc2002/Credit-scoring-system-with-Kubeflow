"""Verify a landing batch and load it into ClickHouse bronze, repeatably.

ClickHouse has no multi-statement transactions, so each table is inserted into a staging
table and moved over the batch's partition with one atomic REPLACE PARTITION. The ledger row
in Postgres (ops.ingestion_batches) is written last: a load that failed anywhere has no row
and is simply run again. A Postgres advisory lock serialises loads of the same batch.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from hashlib import sha256

import pyarrow as pa
import pyarrow.parquet as pq
from clickhouse_connect.driver.client import Client
from psycopg.types.json import Jsonb

from data_platform import db, storage
from data_platform.generation.schema import (
    TABLES,
    arrow_schema,
    required_columns,
    synthetic_application_date,
)

BATCH_ROWS = 100_000
_BATCH_ID = re.compile(r"[A-Za-z0-9_.:+-]{1,200}")


class LoadError(RuntimeError):
    pass


def _conform(batch: pa.RecordBatch, table: str) -> pa.Table:
    """Order and type the columns as bronze expects, deriving application_date if absent."""
    data = pa.Table.from_batches([batch])
    if table == "applications" and "application_date" not in data.column_names:
        dates = [synthetic_application_date(i) for i in data["sk_id_curr"].to_pylist()]
        data = data.append_column("application_date", pa.array(dates, pa.date32()))
    schema = arrow_schema(table)
    if set(data.column_names) != set(schema.names):
        diff = sorted(set(data.column_names) ^ set(schema.names))
        raise LoadError(f"{table}: columns differ from the bronze table: {diff}")
    data = data.select(schema.names).cast(schema)
    # ClickHouse would silently store a null key as 0.
    nulls = [name for name in required_columns(table) if data[name].null_count]
    if nulls:
        raise LoadError(f"{table}: null values in key columns {sorted(nulls)}")
    return data


def _stage(
    client: Client,
    staging: str,
    table: str,
    parquet: pq.ParquetFile,
    batch_id: str,
    file: str,
    ingested_at: datetime,
) -> int:
    client.command(f"DROP TABLE IF EXISTS {staging} SYNC")
    client.command(f"CREATE TABLE {staging} AS bronze.{table}")
    for batch in parquet.iter_batches(BATCH_ROWS):
        data = _conform(batch, table)
        for name, value in (
            ("_batch_id", pa.scalar(batch_id)),
            ("_source_file", pa.scalar(file)),
            ("_ingested_at", pa.scalar(ingested_at, pa.timestamp("us", tz="UTC"))),
        ):
            data = data.append_column(name, pa.repeat(value, data.num_rows))
        client.insert_arrow(staging, data)
    return client.query(f"SELECT count() FROM {staging}").result_rows[0][0]


def load(source: str, batch_id: str) -> dict:
    """Load `<source>/manifest.json` and its files. Re-running a completed batch is a no-op."""
    if not _BATCH_ID.fullmatch(batch_id):
        raise LoadError(f"batch id {batch_id!r} must match {_BATCH_ID.pattern}")
    filesystem, root = storage.resolve(source)
    raw_manifest = storage.read_bytes(filesystem, f"{root}/manifest.json")
    manifest = json.loads(raw_manifest)
    digest = sha256(raw_manifest).hexdigest()
    unknown = set(manifest["tables"]) - set(TABLES)
    if unknown:
        raise LoadError(f"manifest names unknown tables: {sorted(unknown)}")
    for table, meta in manifest["tables"].items():
        if storage.sha256_of(filesystem, f"{root}/{meta['file']}") != meta["sha256"]:
            raise LoadError(f"{meta['file']}: sha256 does not match the manifest ({table})")

    client = db.clickhouse()
    with db.app_connect() as conn:
        db.apply_app_ddl(conn)
        db.apply_clickhouse_ddl(client)
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (batch_id,))
            seen = conn.execute(
                "SELECT manifest_sha256, row_counts FROM ops.ingestion_batches WHERE batch_id = %s",
                (batch_id,),
            ).fetchone()
            if seen:
                if seen[0] != digest:
                    raise LoadError(f"batch {batch_id!r} was already loaded with different content")
                return {"batch_id": batch_id, "status": "skipped", "rows": seen[1]}
            counts = _replace_partitions(client, filesystem, root, manifest, batch_id)
            conn.execute(
                "INSERT INTO ops.ingestion_batches (batch_id, source, manifest_sha256, row_counts) "
                "VALUES (%s, %s, %s, %s)",
                (batch_id, source, digest, Jsonb(counts)),
            )
    return {"batch_id": batch_id, "status": "loaded", "rows": counts}


def _replace_partitions(client, filesystem, root: str, manifest: dict, batch_id: str) -> dict:
    """Stage and verify every table first, then swap the batch's partition table by table."""
    suffix = sha256(batch_id.encode()).hexdigest()[:12]
    staging = {table: f"bronze._staging_{table}_{suffix}" for table in manifest["tables"]}
    partition = f"'{batch_id}'"  # safe to inline: batch_id matches _BATCH_ID
    ingested_at = datetime.now(UTC)
    counts = {}
    try:
        for table, meta in manifest["tables"].items():
            with filesystem.open_input_file(f"{root}/{meta['file']}") as handle:
                counts[table] = _stage(
                    client,
                    staging[table],
                    table,
                    pq.ParquetFile(handle),
                    batch_id,
                    meta["file"],
                    ingested_at,
                )
            if counts[table] != meta["rows"]:
                raise LoadError(f"{table}: staged {counts[table]} rows, expected {meta['rows']}")
        for table in TABLES:
            if table not in staging:  # left over from an interrupted load with other content
                client.command(f"ALTER TABLE bronze.{table} DROP PARTITION {partition}")
            elif counts[table]:
                client.command(
                    f"ALTER TABLE bronze.{table} REPLACE PARTITION {partition} "
                    f"FROM {staging[table]}"
                )
            else:
                client.command(f"ALTER TABLE bronze.{table} DROP PARTITION {partition}")
    finally:
        for name in staging.values():
            client.command(f"DROP TABLE IF EXISTS {name} SYNC")
    return counts
