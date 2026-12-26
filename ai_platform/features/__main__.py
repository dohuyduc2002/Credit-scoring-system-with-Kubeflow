"""Feature store commands.

python -m ai_platform.features apply        # register the definitions (idempotent)
python -m ai_platform.features materialize  # copy the loan history into Redis (after each dbt run)
python -m ai_platform.features serve        # HTTP server for online reads
python -m ai_platform.features serve --role push  # HTTP server for stream pushes
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import UTC, datetime, timedelta

import uvicorn

from ai_platform.features import names
from ai_platform.features.config import feature_store
from ai_platform.features.definitions import objects
from ai_platform.features.server import ROUTES

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def apply() -> None:
    feature_store().apply(objects())


def materialize(start: datetime = EPOCH, end: datetime | None = None) -> None:
    """Load the latest history of earlier loans of every applicant; safe to repeat.

    The application and bureau views are left alone: only the stream writes them.
    """
    end = end or datetime.now(UTC) + timedelta(days=1)
    feature_store(overwrite_online=True).materialize(start, end, feature_views=[names.HISTORY_VIEW])


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("apply")
    load = commands.add_parser("materialize")
    load.add_argument("--start", type=_timestamp, default=EPOCH, help="ISO 8601, default: all")
    load.add_argument("--end", type=_timestamp, help="ISO 8601, default: now")
    server = commands.add_parser("serve")
    server.add_argument("--role", choices=sorted(ROUTES), default="read")
    server.add_argument("--host", default="0.0.0.0")
    server.add_argument("--port", type=int, default=6566)
    server.add_argument("--workers", type=int, default=1)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    if args.command == "serve":
        uvicorn.run(
            f"ai_platform.features.server:{args.role}_app",
            factory=True,
            host=args.host,
            port=args.port,
            workers=args.workers,
            access_log=False,
        )
        return
    if args.command == "apply":
        apply()
    else:
        materialize(args.start, args.end)
    print(json.dumps({"command": args.command, "project": names.PROJECT}))


if __name__ == "__main__":
    main()
