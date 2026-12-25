"""Runtime configuration from the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

from psycopg.conninfo import make_conninfo

MODEL_NAME = "credit-underwriting"


def _warehouse_dsn() -> str:
    return make_conninfo(
        host=os.getenv("WAREHOUSE_HOST", "localhost"),
        port=os.getenv("WAREHOUSE_PORT", "5432"),
        user=os.getenv("WAREHOUSE_USER", "credit_api"),
        password=os.getenv("WAREHOUSE_PASSWORD", ""),
        dbname=os.getenv("WAREHOUSE_DB", "credit"),
        connect_timeout="3",
        # A SQL_ASCII database would otherwise hand text columns back as bytes.
        client_encoding="utf8",
    )


@dataclass(frozen=True)
class Settings:
    warehouse_dsn: str = field(default_factory=_warehouse_dsn)
    scorer_url: str = field(
        default_factory=lambda: os.getenv(
            "SCORER_URL", "http://credit-scorer.credit-serving.svc.cluster.local"
        )
    )
    scorer_model: str = field(default_factory=lambda: os.getenv("SCORER_MODEL", "credit-scorer"))
    scorer_timeout: float = field(
        default_factory=lambda: float(os.getenv("SCORER_TIMEOUT_SECONDS", "2"))
    )
    scorer_retries: int = field(default_factory=lambda: int(os.getenv("SCORER_RETRIES", "2")))
    db_timeout: float = field(default_factory=lambda: float(os.getenv("DB_TIMEOUT_SECONDS", "2")))
    otlp_endpoint: str | None = field(
        default_factory=lambda: os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    )
