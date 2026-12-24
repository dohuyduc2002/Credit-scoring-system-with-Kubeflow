"""Configuration read from the environment."""

import os

from psycopg.conninfo import make_conninfo


class ConfigError(RuntimeError):
    pass


def require(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise ConfigError(f"environment variable {name} is required")
    return value


def warehouse_conninfo(*, read_only: bool) -> str:
    """libpq connection string for the warehouse, with a server-side statement timeout."""
    options = f"-c statement_timeout={int(os.environ.get('DB_STATEMENT_TIMEOUT_MS', '5000'))}"
    if read_only:
        options += " -c default_transaction_read_only=on"
    return make_conninfo(
        host=require("WAREHOUSE_HOST"),
        port=os.environ.get("WAREHOUSE_PORT", "5432"),
        user=require("WAREHOUSE_USER"),
        password=os.environ.get("WAREHOUSE_PASSWORD", ""),
        dbname=os.environ.get("WAREHOUSE_DB", "credit"),
        connect_timeout=5,
        options=options,
    )
