"""Export gold.feat_applicant_credit as an immutable, chronologically split training snapshot.

train/validation/test hold labelled applications split 70/15/15 by event_timestamp (no
timestamp appears in two splits); score holds the unlabelled applications.
"""

from __future__ import annotations

import io
import json
import os
from datetime import UTC, datetime
from hashlib import sha256

import pandas as pd
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from data_platform import db, storage
from data_platform.contracts import FEATURE_CONTRACT, load_contract
from data_platform.manifest import dumps

_ARROW = {
    "bigint": pa.int64(),
    "integer": pa.int32(),
    "double precision": pa.float64(),
    "text": pa.string(),
    "timestamptz": pa.timestamp("us", tz="UTC"),
}
SPLITS = ("train", "validation", "test", "score")


def default_destination() -> str:
    return f"s3://{os.environ.get('LAKE_BUCKET', 'credit-lake')}/snapshots/training"


def read_features() -> pa.Table:
    contract = load_contract(FEATURE_CONTRACT)
    names = [c["name"] for c in contract["columns"]]
    query = (
        f"SELECT {', '.join(names)} FROM {contract['table']} ORDER BY event_timestamp, sk_id_curr"
    )
    with db.connect() as conn:
        rows = conn.execute(query).fetchall()
    columns = list(zip(*rows, strict=True)) if rows else [[] for _ in names]
    return pa.table(
        [
            pa.array(values, _ARROW[c["type"]])
            for values, c in zip(columns, contract["columns"], strict=True)
        ],
        names=names,
    )


def split(features: pa.Table) -> tuple[dict[str, pa.Table], dict[str, str]]:
    """Split a table sorted by event_timestamp; returns the splits and their cutoffs."""
    frame = features.select(["event_timestamp", "target"]).to_pandas()
    labelled = frame["target"].notna()
    times = frame.loc[labelled, "event_timestamp"]
    if times.empty:
        raise ValueError("no labelled rows to build a snapshot from")
    cut_train = times.iloc[int(len(times) * 0.70)]
    cut_validation = times.iloc[int(len(times) * 0.85)]
    when = frame["event_timestamp"]
    masks = {
        "train": labelled & (when < cut_train),
        "validation": labelled & (when >= cut_train) & (when < cut_validation),
        "test": labelled & (when >= cut_validation),
        "score": ~labelled,
    }
    empty = [name for name in SPLITS[:3] if not masks[name].any()]
    if empty:
        raise ValueError(f"too few distinct timestamps: empty splits {empty}")
    parts = {name: features.filter(pa.array(masks[name].to_numpy())) for name in SPLITS}
    cutoffs = {
        "train_end": pd.Timestamp(cut_train).isoformat(),
        "validation_end": pd.Timestamp(cut_validation).isoformat(),
    }
    return parts, cutoffs


def _content_id(parts: dict[str, pa.Table], contract_sha: str) -> str:
    """Hash of the data itself. created_at records load time, so it is left out."""
    digest = sha256(contract_sha.encode())
    for name in SPLITS:
        buffer = io.BytesIO()
        pacsv.write_csv(parts[name].drop_columns(["created_at"]), buffer)
        digest.update(name.encode() + buffer.getvalue())
    return digest.hexdigest()[:16]


def export_snapshot(destination: str | None = None) -> dict:
    """Write `<destination>/<snapshot_id>/`. An existing snapshot is returned unchanged."""
    contract_sha = sha256(FEATURE_CONTRACT.read_bytes()).hexdigest()
    parts, cutoffs = split(read_features())
    snapshot_id = _content_id(parts, contract_sha)
    destination = (destination or default_destination()).rstrip("/")
    location = f"{destination}/{snapshot_id}"
    filesystem, root = storage.resolve(location)
    manifest_path = f"{root}/manifest.json"
    if storage.exists(filesystem, manifest_path):
        manifest = json.loads(storage.read_bytes(filesystem, manifest_path))
        return manifest | {"location": location}

    filesystem.create_dir(root, recursive=True)
    files = {}
    for name in SPLITS:
        buffer = io.BytesIO()
        pq.write_table(parts[name], buffer, compression="zstd")
        data = buffer.getvalue()
        storage.write_bytes(filesystem, f"{root}/{name}.parquet", data)
        files[f"{name}.parquet"] = {
            "rows": parts[name].num_rows,
            "sha256": sha256(data).hexdigest(),
        }
    manifest = {
        "snapshot_id": snapshot_id,
        "created_at": datetime.now(UTC).isoformat(),
        "contract_sha256": contract_sha,
        "files": files,
        "cutoffs": cutoffs,
    }
    # The manifest is written last: its presence marks the snapshot as complete.
    storage.write_bytes(filesystem, manifest_path, dumps(manifest))
    return manifest | {"location": location}
