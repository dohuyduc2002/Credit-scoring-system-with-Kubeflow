"""CLI: python -m data_platform.generation --rows N --seed S --shards K --workers W --out DIR"""

from __future__ import annotations

import argparse
import json
from dataclasses import fields
from pathlib import Path

from .config import GeneratorConfig
from .writer import generate


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m data_platform.generation")
    defaults = GeneratorConfig(rows=8)
    for field in fields(GeneratorConfig):
        default = getattr(defaults, field.name)
        parser.add_argument(
            f"--{field.name.replace('_', '-')}",
            type=type(default),
            default=10_000 if field.name == "rows" else default,
        )
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--out", type=Path, required=True)
    args = vars(parser.parse_args(argv))
    out, workers = args.pop("out"), args.pop("workers")
    manifest = generate(GeneratorConfig(**args), out, workers)
    rows = {table: meta["rows"] for table, meta in manifest["tables"].items()}
    print(json.dumps({"out": str(out), "rows": rows, "observed": manifest["observed"]}))


if __name__ == "__main__":
    main()
