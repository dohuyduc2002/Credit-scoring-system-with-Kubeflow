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


def app_db_conninfo(*, read_only: bool) -> str:
    """libpq connection string for the application database, with a server-side statement timeout."""
    options = f"-c statement_timeout={int(os.environ.get('DB_STATEMENT_TIMEOUT_MS', '5000'))}"
    if read_only:
        options += " -c default_transaction_read_only=on"
    return make_conninfo(
        host=require("APP_DB_HOST"),
        port=os.environ.get("APP_DB_PORT", "5432"),
        user=require("APP_DB_USER"),
        password=os.environ.get("APP_DB_PASSWORD", ""),
        dbname=os.environ.get("APP_DB_NAME", "credit"),
        connect_timeout=5,
        options=options,
    )
