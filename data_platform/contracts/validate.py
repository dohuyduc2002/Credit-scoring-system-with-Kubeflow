"""Compare the contract YAML files with the columns that actually exist in the warehouse.

python -m data_platform.contracts.validate
"""

from __future__ import annotations

import sys

from psycopg import Connection, sql

from data_platform import db
from data_platform.contracts import FEATURE_CONTRACT, all_contracts, load_contract

_ALIASES = {"timestamp with time zone": "timestamptz"}


def violations(conn: Connection, contract: dict) -> list[str]:
    table = contract["table"]
    schema, name = table.split(".")
    actual = {
        column: _ALIASES.get(kind, kind)
        for column, kind in conn.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (schema, name),
        ).fetchall()
    }
    if not actual:
        return [f"{table}: table does not exist"]
    expected = {c["name"]: c for c in contract["columns"]}
    found = [f"{table}.{c}: missing column" for c in expected if c not in actual]
    found += [f"{table}.{c}: column not in the contract" for c in actual if c not in expected]
    for column, spec in expected.items():
        if column not in actual:
            continue
        if actual[column] != spec["type"]:
            found.append(f"{table}.{column}: type {actual[column]}, contract {spec['type']}")
        if not spec["nullable"]:
            query = sql.SQL("SELECT EXISTS (SELECT 1 FROM {} WHERE {} IS NULL)").format(
                sql.Identifier(schema, name), sql.Identifier(column)
            )
            if conn.execute(query).fetchone()[0]:
                found.append(f"{table}.{column}: contains nulls but is not nullable")
    # Feature order is part of the model interface.
    feature_table = load_contract(FEATURE_CONTRACT)["table"]
    if table == feature_table and not found and list(actual) != list(expected):
        found.append(f"{table}: column order differs from the contract")
    return found


def main() -> None:
    with db.connect() as conn:
        found = [line for contract in all_contracts() for line in violations(conn, contract)]
    print("\n".join(found) or f"{len(all_contracts())} contracts match the warehouse")
    sys.exit(1 if found else 0)


if __name__ == "__main__":
    main()
