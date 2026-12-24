"""Verify a landing batch and COPY it into bronze, atomically and once per batch_id."""

from __future__ import annotations

import io
import json
from hashlib import sha256

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from psycopg import Connection, sql
from psycopg.types.json import Jsonb

from data_platform import db, storage
from data_platform.generation.schema import TABLES, arrow_schema, synthetic_application_date

BATCH_ROWS = 50_000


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
    return data.select(schema.names).cast(schema)


def _copy(conn: Connection, table: str, parquet: pq.ParquetFile, batch_id: str, file: str) -> int:
    columns = [name for name, _ in TABLES[table]] + ["_batch_id", "_source_file"]
    statement = sql.SQL("COPY bronze.{} ({}) FROM STDIN (FORMAT csv)").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    rows = 0
    with conn.cursor() as cursor, cursor.copy(statement) as copy:
        for batch in parquet.iter_batches(BATCH_ROWS):
            data = _conform(batch, table)
            for name, value in (("_batch_id", batch_id), ("_source_file", file)):
                data = data.append_column(name, pa.repeat(value, data.num_rows))
            buffer = io.BytesIO()
            # Nulls are written as empty unquoted fields, which COPY csv reads back as NULL.
            pacsv.write_csv(data, buffer, pacsv.WriteOptions(include_header=False))
            copy.write(buffer.getvalue())
            rows += data.num_rows
    return rows


def load(source: str, batch_id: str) -> dict:
    """Load `<source>/manifest.json` and its files. Re-running the same batch is a no-op."""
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

    with db.connect() as conn:
        db.apply_ddl(conn)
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
            counts = {}
            for table, meta in manifest["tables"].items():
                with filesystem.open_input_file(f"{root}/{meta['file']}") as handle:
                    counts[table] = _copy(
                        conn, table, pq.ParquetFile(handle), batch_id, meta["file"]
                    )
                if counts[table] != meta["rows"]:
                    raise LoadError(
                        f"{table}: loaded {counts[table]} rows, expected {meta['rows']}"
                    )
            conn.execute(
                "INSERT INTO ops.ingestion_batches (batch_id, source, manifest_sha256, row_counts) "
                "VALUES (%s, %s, %s, %s)",
                (batch_id, source, digest, Jsonb(counts)),
            )
    return {"batch_id": batch_id, "status": "loaded", "rows": counts}
