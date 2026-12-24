"""CLI: python -m data_platform.ingestion <init|load|prepare-kaggle|export-snapshot|...>"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from data_platform import db


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m data_platform.ingestion")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="create warehouse schemas and tables")
    load = commands.add_parser("load", help="load a landing batch into bronze")
    load.add_argument("--source", required=True, help="directory or s3://bucket/landing/<batch>")
    load.add_argument("--batch-id", required=True)
    kaggle = commands.add_parser("prepare-kaggle", help="Kaggle CSVs -> landing layout")
    kaggle.add_argument("--input", type=Path, required=True)
    kaggle.add_argument("--out", type=Path, required=True)
    export = commands.add_parser("export-snapshot", help="write a training snapshot")
    export.add_argument("--dest", help="directory or s3:// prefix (default: lake bucket)")
    commands.add_parser("publish-metrics", help="MetricFlow queries -> gold.metric_daily")
    args = parser.parse_args(argv)

    # Imports are local so that loading does not require dbt or MetricFlow to be importable.
    if args.command == "init":
        with db.connect() as conn:
            db.apply_ddl(conn)
        result: object = {"status": "ok"}
    elif args.command == "load":
        from .load import load as load_batch

        result = load_batch(args.source, args.batch_id)
    elif args.command == "prepare-kaggle":
        from .kaggle import prepare_kaggle

        result = prepare_kaggle(args.input, args.out)
    elif args.command == "export-snapshot":
        from .snapshot import export_snapshot

        result = export_snapshot(args.dest)
    else:
        from .metrics import publish_metrics

        result = publish_metrics()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
