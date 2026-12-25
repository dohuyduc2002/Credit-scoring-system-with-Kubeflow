"""Training snapshots: fetch from S3 or disk, verify against the manifest, load."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import pandas as pd

from ai_platform.ml.contract import FeatureContract

SPLITS = ("train", "validation", "test")


@dataclass(frozen=True)
class Snapshot:
    snapshot_id: str
    sha256: str
    splits: dict[str, pd.DataFrame]


def fetch_snapshot(uri: str, destination: Path) -> Path:
    """Copy the manifest and the labelled splits of ``uri`` into ``destination``."""
    destination.mkdir(parents=True, exist_ok=True)
    names = ["manifest.json", *(f"{split}.parquet" for split in SPLITS)]
    parsed = urlsplit(uri)
    if parsed.scheme == "s3":
        import boto3

        client = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT_URL"))
        prefix = parsed.path.strip("/")
        for name in names:
            client.download_file(parsed.netloc, f"{prefix}/{name}", str(destination / name))
    elif parsed.scheme in ("", "file"):
        for name in names:
            shutil.copyfile(Path(parsed.path) / name, destination / name)
    else:
        raise ValueError(f"unsupported snapshot URI: {uri}")
    return destination


def load_snapshot(directory: Path, contract: FeatureContract) -> Snapshot:
    """Load a fetched snapshot, refusing data that does not match its manifest or the contract."""
    raw = (directory / "manifest.json").read_bytes()
    manifest = json.loads(raw)
    if manifest["contract_sha256"] != contract.sha256:
        raise ValueError("snapshot was exported with a different feature contract")
    files = {name.removesuffix(".parquet"): meta for name, meta in manifest["files"].items()}
    splits = {}
    for split in SPLITS:
        path = directory / f"{split}.parquet"
        if hashlib.sha256(path.read_bytes()).hexdigest() != files[split]["sha256"]:
            raise ValueError(f"checksum mismatch for {path.name}")
        frame = pd.read_parquet(path)
        if len(frame) != files[split]["rows"]:
            raise ValueError(f"row count mismatch for {path.name}")
        frame = frame[frame[contract.target].notna()].reset_index(drop=True)
        if frame[contract.target].nunique() != 2:
            raise ValueError(f"{split} split needs both classes")
        splits[split] = frame
    return Snapshot(manifest["snapshot_id"], hashlib.sha256(raw).hexdigest(), splits)


def read_snapshot(uri: str, contract: FeatureContract, workdir: Path) -> Snapshot:
    return load_snapshot(fetch_snapshot(uri, workdir), contract)
