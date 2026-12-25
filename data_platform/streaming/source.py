"""The simulated loan system: database `homecredit`, schema `record`, captured by Debezium.

    python -m data_platform.streaming.source init
    python -m data_platform.streaming.source seed --rows 1000 --seed 42
    python -m data_platform.streaming.source replay --rows 1000 --seed 42 --changes 500 --rate 20

Connects with SOURCE_DB_HOST/PORT/NAME/USER/PASSWORD. `init` needs the database owner (it
creates the publication) and an existing `debezium` role. Rows come from the deterministic
generator: `seed` loads its history, `replay` then delivers its late rows as inserts and
keeps updating and deleting, in an order fixed by the seed.
"""

from __future__ import annotations

import argparse
import os
import time

import numpy as np
import pandas as pd
import psycopg
from psycopg import sql

from data_platform.generation.config import GeneratorConfig
from data_platform.generation.schema import TABLES, required_columns
from data_platform.generation.shard import build_shard

PUBLICATION = "credit_cdc"
# Source table -> generator table.
SOURCE_TABLES = {
    "application": "applications",
    "bureau": "bureau",
    "bureau_balance": "bureau_balance",
}
PRIMARY_KEYS = {
    "application": ("sk_id_curr",),
    "bureau": ("sk_id_bureau",),
    "bureau_balance": ("sk_id_bureau", "months_balance"),
}
_TYPES = {"i": "bigint", "f": "double precision", "s": "text", "d": "date"}


def connect(**options) -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("SOURCE_DB_HOST", "localhost"),
        port=int(os.environ.get("SOURCE_DB_PORT", "5432")),
        dbname=os.environ.get("SOURCE_DB_NAME", "homecredit"),
        user=os.environ.get("SOURCE_DB_USER", "postgres"),
        password=os.environ.get("SOURCE_DB_PASSWORD") or None,
        **options,
    )


def ddl() -> str:
    statements = ["CREATE SCHEMA IF NOT EXISTS record;"]
    for table, generated in SOURCE_TABLES.items():
        required = required_columns(generated) | set(PRIMARY_KEYS[table])
        columns = [
            f"    {name} {_TYPES[kind]}{' NOT NULL' if name in required else ''}"
            for name, kind in TABLES[generated]
        ]
        columns.append(f"    PRIMARY KEY ({', '.join(PRIMARY_KEYS[table])})")
        if table == "bureau":
            columns.append("    FOREIGN KEY (sk_id_curr) REFERENCES record.application")
        body = ",\n".join(columns)
        statements.append(f"CREATE TABLE IF NOT EXISTS record.{table} (\n{body}\n);")
    captured = ", ".join(f"record.{table}" for table in [*SOURCE_TABLES, "debezium_heartbeat"])
    statements.append(f"""
-- Deletes and updates carry the whole old row.
ALTER TABLE record.bureau REPLICA IDENTITY FULL;
ALTER TABLE record.bureau_balance REPLICA IDENTITY FULL;
-- Debezium writes here so that its replication slot advances while these tables are quiet.
CREATE TABLE IF NOT EXISTS record.debezium_heartbeat (id int PRIMARY KEY, at timestamptz);
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = '{PUBLICATION}') THEN
        CREATE PUBLICATION {PUBLICATION} FOR TABLE {captured};
    END IF;
END $$;
GRANT USAGE ON SCHEMA record TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA record TO debezium;
GRANT INSERT, UPDATE ON record.debezium_heartbeat TO debezium;""")
    return "\n".join(statements) + "\n"


def history(config: GeneratorConfig) -> tuple[dict[str, pd.DataFrame], dict[str, pd.DataFrame]]:
    """(rows to seed, rows arriving late) per source table, unique on the primary key."""
    shards = [build_shard(config, index) for index in range(config.shards)]
    seeded, late = {}, {}
    for table, generated in SOURCE_TABLES.items():
        keys = list(PRIMARY_KEYS[table])
        main = pd.concat([s.main[generated] for s in shards]).drop_duplicates(keys)
        seeded[table] = main
        arriving = [s.late[generated] for s in shards if generated in s.late]
        if arriving:
            late[table] = pd.concat(arriving).drop_duplicates(keys)
    return seeded, late


def _records(frame: pd.DataFrame) -> list[dict]:
    """Rows as plain Python values, NaN and NA as None."""
    plain = frame.astype(object).where(frame.notna(), None)
    return [
        {name: value.item() if isinstance(value, np.generic) else value for name, value in r.items()}
        for r in plain.to_dict("records")
    ]


def seed(conn: psycopg.Connection, config: GeneratorConfig) -> dict[str, int]:
    """Load the history once; rows already present are kept."""
    frames, _ = history(config)
    counts = {}
    with conn.transaction(), conn.cursor() as cursor:
        for table, frame in frames.items():
            columns = sql.SQL(", ").join(map(sql.Identifier, frame.columns))
            cursor.execute(
                f"CREATE TEMP TABLE seed_{table} (LIKE record.{table}) ON COMMIT DROP"
            )
            copy = sql.SQL("COPY {} ({}) FROM STDIN").format(sql.Identifier(f"seed_{table}"), columns)
            with cursor.copy(copy) as stream:
                for row in _records(frame):
                    stream.write_row(list(row.values()))
            cursor.execute(
                f"INSERT INTO record.{table} SELECT * FROM seed_{table} ON CONFLICT DO NOTHING"
            )
            counts[table] = cursor.rowcount
    return counts


def _insert(cursor, table: str, row: dict) -> None:
    cursor.execute(
        sql.SQL("INSERT INTO record.{} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
            sql.Identifier(table),
            sql.SQL(", ").join(map(sql.Identifier, row)),
            sql.SQL(", ").join(sql.Placeholder() * len(row)),
        ),
        list(row.values()),
    )


def _random_row(cursor, table: str, rng: np.random.Generator) -> tuple | None:
    keys = ", ".join(PRIMARY_KEYS[table])
    cursor.execute(f"SELECT count(*) FROM record.{table}")
    count = cursor.fetchone()[0]
    if not count:
        return None
    cursor.execute(
        f"SELECT {keys} FROM record.{table} ORDER BY {keys} OFFSET %s LIMIT 1",
        [int(rng.integers(count))],
    )
    return cursor.fetchone()


def _change(cursor, rng: np.random.Generator, pending: list[tuple[str, dict]]) -> str:
    """One random change; returns what it did."""
    action = rng.choice(
        ["insert", "debt", "overdue", "close", "status", "delete_credit", "delete_month"],
        p=[0.25, 0.2, 0.15, 0.1, 0.18, 0.07, 0.05],
    )
    if action == "insert" and pending:
        table, row = pending.pop(0)
        _insert(cursor, table, row)
        return f"insert_{table}"
    table = "bureau_balance" if action in ("status", "delete_month") else "bureau"
    key = _random_row(cursor, table, rng)
    if key is None:
        return "none"
    if action == "delete_month":
        cursor.execute(
            "DELETE FROM record.bureau_balance WHERE sk_id_bureau = %s AND months_balance = %s",
            key,
        )
    elif action == "status":
        cursor.execute(
            "UPDATE record.bureau_balance SET status = %s "
            "WHERE sk_id_bureau = %s AND months_balance = %s",
            [str(rng.choice(["0", "1", "C", "3", "4", "5"])), *key],
        )
    elif action == "delete_credit":
        cursor.execute("DELETE FROM record.bureau WHERE sk_id_bureau = %s", key)
    elif action == "close":
        cursor.execute(
            "UPDATE record.bureau SET credit_active = 'Closed', amt_credit_sum_debt = 0 "
            "WHERE sk_id_bureau = %s",
            key,
        )
    elif action == "overdue":
        amount = 0.0 if rng.random() < 0.4 else round(float(rng.lognormal(8, 1)), 2)
        cursor.execute(
            "UPDATE record.bureau SET amt_credit_sum_overdue = %s WHERE sk_id_bureau = %s",
            [amount, *key],
        )
    else:  # "debt", or "insert" with nothing left to insert
        amount = None if rng.random() < 0.1 else round(float(rng.lognormal(11, 1)), 2)
        cursor.execute(
            "UPDATE record.bureau SET amt_credit_sum_debt = %s WHERE sk_id_bureau = %s",
            [amount, *key],
        )
    return str(action)


def replay(conn: psycopg.Connection, config: GeneratorConfig, changes: int,
           rate: float) -> dict[str, int]:  # fmt: skip
    """Apply `changes` changes, one transaction each, at most `rate` per second (0 = no limit)."""
    _, late = history(config)
    pending = [(table, row) for table, frame in late.items() for row in _records(frame)]
    rng = np.random.default_rng([config.seed, changes])
    rng.shuffle(pending)
    done: dict[str, int] = {}
    started = time.monotonic()
    with conn.cursor() as cursor:
        for index in range(changes):
            with conn.transaction():
                action = _change(cursor, rng, pending)
            done[action] = done.get(action, 0) + 1
            if rate > 0:
                time.sleep(max(0.0, started + (index + 1) / rate - time.monotonic()))
    return done


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m data_platform.streaming.source")
    parser.add_argument("command", choices=["init", "seed", "replay"])
    parser.add_argument("--rows", type=int, default=1000, help="applicants")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--changes", type=int, default=500)
    parser.add_argument("--rate", type=float, default=20.0, help="changes per second, 0 = no limit")
    args = parser.parse_args(argv)
    config = GeneratorConfig(rows=args.rows, seed=args.seed, shards=min(8, args.rows))
    with connect(autocommit=True) as conn:
        if args.command == "init":
            conn.execute(ddl())
            print("source schema ready")
        elif args.command == "seed":
            print(seed(conn, config))
        else:
            print(replay(conn, config, args.changes, args.rate))


if __name__ == "__main__":
    main()
