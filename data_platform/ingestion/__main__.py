"""CLI: python -m data_platform.ingestion <init|load|load-policies|prepare-kaggle|publish-metrics|...>"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from data_platform import db


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m data_platform.ingestion")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="create ClickHouse and Postgres databases and tables")
    load = commands.add_parser("load", help="load a landing batch into bronze")
    load.add_argument("--source", required=True, help="directory or s3://bucket/landing/<batch>")
    load.add_argument("--batch-id", required=True)
    commands.add_parser("load-policies", help="credit policies -> bronze.policy_sections")
    kaggle = commands.add_parser("prepare-kaggle", help="Kaggle CSVs -> landing layout")
    kaggle.add_argument("--input", type=Path, required=True)
    kaggle.add_argument("--out", type=Path, required=True)
    export = commands.add_parser("export-snapshot", help="write a training snapshot")
    export.add_argument("--dest", help="directory or s3:// prefix (default: lake bucket)")
    commands.add_parser("publish-metrics", help="MetricFlow queries -> gold.metric_daily")
    commands.add_parser("publish-serving", help="copy gold.metric_daily to Postgres serving")
    args = parser.parse_args(argv)

    # Imports are local so that loading does not require dbt or MetricFlow to be importable.
    if args.command == "init":
        with db.app_connect() as conn:
            db.apply_app_ddl(conn)
        db.apply_clickhouse_ddl(db.clickhouse())
        result: object = {"status": "ok"}
    elif args.command == "load":
        from .load import load as load_batch

        result = load_batch(args.source, args.batch_id)
    elif args.command == "load-policies":
        from .policies import load_policies

        result = load_policies()
    elif args.command == "prepare-kaggle":
        from .kaggle import prepare_kaggle

        result = prepare_kaggle(args.input, args.out)
    elif args.command == "export-snapshot":
        from .snapshot import export_snapshot

        result = export_snapshot(args.dest)
    elif args.command == "publish-serving":
        from .serving import publish_serving

        result = publish_serving()
    else:
        from .metrics import publish_metrics

        result = publish_metrics()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
