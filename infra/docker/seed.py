"""Generate synthetic data and upload it as landing batches (the generator writes local files).

``python seed.py --batch-id 2026-12-24``: the main delivery becomes ``landing/<batch_id>/`` and
the late-arriving delivery ``landing/<batch_id>-late/``.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from data_platform import storage


def upload_batch(source: Path, destination: str) -> None:
    """Copy one batch directory, manifest last so readers never see a partial delivery."""
    filesystem, root = storage.resolve(destination)
    filesystem.create_dir(root, recursive=True)
    files = sorted(p for p in source.iterdir() if p.is_file())
    for path in sorted(files, key=lambda p: p.name == "manifest.json"):
        storage.write_bytes(filesystem, f"{root}/{path.name}", path.read_bytes())


def seed(landing: str, batch_id: str, rows: int, seed_value: int) -> list[str]:
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(
            [sys.executable, "-m", "data_platform.generation", "--rows", str(rows)]
            + ["--seed", str(seed_value), "--out", tmp],
            check=True,
        )
        uploaded = []
        for source, name in ((Path(tmp), batch_id), (Path(tmp) / "late", f"{batch_id}-late")):
            if (source / "manifest.json").exists():
                upload_batch(source, f"{landing.rstrip('/')}/{name}")
                uploaded.append(name)
    return uploaded


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--landing", default="s3://credit-lake/landing")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    print(json.dumps({"batches": seed(args.landing, args.batch_id, args.rows, args.seed)}))


if __name__ == "__main__":
    main()
