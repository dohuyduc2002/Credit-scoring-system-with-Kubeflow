"""Configuration from the environment, and the limits in policy.yaml."""

import os
from dataclasses import dataclass, fields
from pathlib import Path

import yaml
from psycopg.conninfo import make_conninfo


class ConfigError(RuntimeError):
    pass


def require(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise ConfigError(f"environment variable {name} is required")
    return value


@dataclass(frozen=True)
class Policy:
    max_steps: int
    max_hypotheses: int
    parallelism: int
    min_group_size: int
    min_effect: float
    top_n: int
    tolerance: float
    plan_repairs: int
    insight_repairs: int
    step_reruns: int
    output_retries: int
    clarify_rounds: int
    run_failures: int
    model_rows: int
    context_passages: int


POLICY = Path(__file__).with_name("policy.yaml")


def load_policy(path: Path = POLICY) -> Policy:
    values = yaml.safe_load(path.read_text())
    if unknown := set(values) ^ {field.name for field in fields(Policy)}:
        raise ConfigError(f"policy.yaml has missing or unknown keys: {sorted(unknown)}")
    return Policy(**values)


def app_db_conninfo(options: str = "") -> str:
    timeout = int(os.environ.get("DB_STATEMENT_TIMEOUT_MS", "15000"))
    return make_conninfo(
        host=require("APP_DB_HOST"),
        port=os.environ.get("APP_DB_PORT", "5432"),
        user=require("APP_DB_USER"),
        password=os.environ.get("APP_DB_PASSWORD", ""),
        dbname=os.environ.get("APP_DB_NAME", "credit"),
        connect_timeout=5,
        options=f"-c statement_timeout={timeout} {options}".strip(),
    )
