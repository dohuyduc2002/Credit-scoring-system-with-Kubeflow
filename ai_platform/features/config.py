"""Feast configuration from the environment: ClickHouse offline, Redis online, SQL registry."""

from __future__ import annotations

import os
from urllib.parse import unquote, urlsplit

from feast import FeatureStore, RepoConfig
from sqlalchemy.engine import URL

from ai_platform.features import names


def redis_connection_string(url: str) -> str:
    """``redis[s]://[user]:password@host:port/db`` in Feast's comma-separated form."""
    parts = urlsplit(url)
    if parts.scheme not in ("redis", "rediss") or not parts.hostname:
        raise ValueError("FEAST_REDIS_URL must look like redis://:password@host:6379/0")
    options = [f"{parts.hostname}:{parts.port or 6379}", f"db={parts.path.strip('/') or 0}"]
    options += ["socket_timeout=2", "socket_connect_timeout=2"]
    for name, value in (("username", parts.username), ("password", parts.password)):
        if value:
            value = unquote(value)
            if "," in value:
                raise ValueError(f"the Redis {name} must not contain a comma")
            options.append(f"{name}={value}")
    if parts.scheme == "rediss":
        options.append("ssl=true")
    return ",".join(options)


def registry_url() -> str:
    return URL.create(
        "postgresql+psycopg",
        username=os.environ["APP_DB_USER"],
        password=os.getenv("APP_DB_PASSWORD") or None,
        host=os.environ["APP_DB_HOST"],
        port=int(os.getenv("APP_DB_PORT", "5432")),
        database=os.getenv("APP_DB_NAME", "credit"),
    ).render_as_string(hide_password=False)


def repo_config(*, overwrite_online: bool = False) -> RepoConfig:
    """``overwrite_online`` writes rows even if Redis already has their event timestamp.

    The batch load needs it: a dbt rebuild corrects values without moving the application
    timestamp. Stream pushes must not use it, so that late messages are dropped.
    """
    return RepoConfig(
        project=names.PROJECT,
        provider="local",
        registry={
            "registry_type": "sql",
            "path": registry_url(),
            "cache_ttl_seconds": 60,
            "sqlalchemy_config_kwargs": {
                "pool_pre_ping": True,
                "connect_args": {
                    "options": "-csearch_path=feast",
                    "client_encoding": "utf8",
                    "connect_timeout": 5,
                },
            },
        },
        # Only apply and materialize read ClickHouse; the feature server needs no credentials.
        offline_store={
            "type": "clickhouse",
            "host": os.getenv("CLICKHOUSE_HOST", ""),
            "port": int(os.getenv("CLICKHOUSE_PORT", "8123")),
            "database": "gold",
            "user": os.getenv("CLICKHOUSE_USER", ""),
            "password": os.getenv("CLICKHOUSE_PASSWORD", ""),
            # Without this, unmatched LEFT JOIN columns come back as 0 or '' instead of null.
            "additional_client_args": {"settings": {"join_use_nulls": 1}},
        },
        online_store={
            "type": "redis",
            "connection_string": redis_connection_string(os.environ["FEAST_REDIS_URL"]),
            "skip_dedup": overwrite_online,
        },
        entity_key_serialization_version=3,
    )


def feature_store(*, overwrite_online: bool = False) -> FeatureStore:
    return FeatureStore(config=repo_config(overwrite_online=overwrite_online))
