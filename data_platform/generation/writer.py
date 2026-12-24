"""Generate shards (optionally in parallel) and write the landing layout with its manifest."""

from __future__ import annotations

import json
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from functools import partial
from multiprocessing import get_context
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from data_platform.manifest import sha256_file, write_manifest

from .config import GeneratorConfig
from .schema import TABLES, arrow_schema
from .shard import HISTORY_TABLES, Shard, build_shard

_SKEW_COLUMNS = ("name_contract_type", "code_gender", "name_income_type")


def _write_table(directory: Path, table: str, frames: list[pd.DataFrame]) -> dict[str, object]:
    path = directory / f"{table}.parquet"
    frame = pd.concat(frames, ignore_index=True)
    arrow = pa.Table.from_pandas(frame, schema=arrow_schema(table), preserve_index=False)
    # Drop the pandas metadata so the bytes depend on the data only.
    pq.write_table(arrow.replace_schema_metadata(None), path, compression="zstd")
    return {"file": path.name, "rows": len(frame), "sha256": sha256_file(path)}


def _shards(config: GeneratorConfig, workers: int) -> list[Shard]:
    build = partial(build_shard, config)
    if workers <= 1:
        return [build(i) for i in range(config.shards)]
    with ProcessPoolExecutor(workers, mp_context=get_context("spawn")) as pool:
        return list(pool.map(build, range(config.shards)))  # map keeps shard order


def generate(config: GeneratorConfig, out: Path, workers: int = 1) -> dict:
    """Write `<out>/<table>.parquet` + manifest.json, and late-arriving rows under `<out>/late`."""
    shards = _shards(config, workers)
    injected: dict[str, Counter] = {}
    for shard in shards:
        for kind, counts in shard.injected.items():
            injected.setdefault(kind, Counter()).update(counts)

    out.mkdir(parents=True, exist_ok=True)
    (out / "late").mkdir(exist_ok=True)
    tables = {t: _write_table(out, t, [s.main[t] for s in shards]) for t in TABLES}
    late = {t: _write_table(out / "late", t, [s.late[t] for s in shards]) for t in HISTORY_TABLES}

    applications = pd.concat([s.main["applications"] for s in shards])
    labelled = config.rows - injected["other"]["unlabelled"]
    common = {"source": "synthetic", "config": asdict(config)}
    manifest = common | {
        "tables": tables,
        "injected": {kind: dict(counts) for kind, counts in injected.items()},
        "observed": {
            "default_rate": round(injected["other"]["defaults"] / max(labelled, 1), 6),
            "category_shares": {
                c: applications[c].value_counts(normalize=True).round(4).sort_index().to_dict()
                for c in _SKEW_COLUMNS
            },
        },
    }
    write_manifest(out / "manifest.json", manifest)
    write_manifest(out / "late" / "manifest.json", common | {"tables": late})
    return json.loads(json.dumps(manifest))
