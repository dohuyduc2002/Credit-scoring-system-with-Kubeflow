"""Compare the contract YAML files with the columns that actually exist in ClickHouse.

python -m data_platform.contracts.validate
"""

from __future__ import annotations

import re
import sys

from clickhouse_connect.driver.client import Client

from data_platform import db
from data_platform.contracts import FEATURE_CONTRACT, all_contracts, load_contract

# Logical contract types in ClickHouse.
CLICKHOUSE_TYPES = {
    "bigint": "Int64",
    "integer": "Int64",
    "double precision": "Float64",
    "text": "String",
    "date": "Date32",
    "boolean": "Bool",
    "timestamptz": "DateTime64(6, 'UTC')",
}
_NULLABLE = re.compile(r"Nullable\((.*)\)")


def violations(client: Client, contract: dict) -> list[str]:
    table = contract["table"]
    database, name = table.split(".")
    actual = dict(
        client.query(
            "SELECT name, type FROM system.columns "
            "WHERE database = {database:String} AND table = {table:String} ORDER BY position",
            parameters={"database": database, "table": name},
        ).result_rows
    )
    if not actual:
        return [f"{table}: table does not exist"]
    expected = {c["name"]: c for c in contract["columns"]}
    found = [f"{table}.{c}: missing column" for c in expected if c not in actual]
    found += [f"{table}.{c}: column not in the contract" for c in actual if c not in expected]
    for column, spec in expected.items():
        if column not in actual:
            continue
        nullable = _NULLABLE.fullmatch(actual[column])
        kind = nullable[1] if nullable else actual[column]
        if kind != CLICKHOUSE_TYPES[spec["type"]]:
            found.append(f"{table}.{column}: type {kind}, contract {spec['type']}")
        if bool(nullable) != spec["nullable"]:
            found.append(f"{table}.{column}: nullable={bool(nullable)}, contract says otherwise")
    # Feature order is part of the model interface.
    feature_table = load_contract(FEATURE_CONTRACT)["table"]
    if table == feature_table and not found and list(actual) != list(expected):
        found.append(f"{table}: column order differs from the contract")
    return found


def main() -> None:
    client = db.clickhouse()
    found = [line for contract in all_contracts() for line in violations(client, contract)]
    print("\n".join(found) or f"{len(all_contracts())} contracts match the warehouse")
    sys.exit(1 if found else 0)


if __name__ == "__main__":
    main()
