"""Fixtures: generated landing data, throwaway ClickHouse and PostgreSQL servers, dbt build."""

from __future__ import annotations

import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from data_platform.generation.config import GeneratorConfig
from data_platform.generation.writer import generate
from tests.data_platform.servers import servers

CONFIG = GeneratorConfig(rows=600, seed=7, shards=3, duplicate_rate=0.02, late_rate=0.05,
                         future_rate=0.05)  # fmt: skip


@pytest.fixture(scope="session")
def warehouse_env(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    yield from servers(tmp_path_factory.mktemp("dbt"))


@pytest.fixture(scope="session")
def config() -> GeneratorConfig:
    return CONFIG


@pytest.fixture(scope="session")
def landing(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("landing")
    generate(CONFIG, out, workers=2)
    return out


@pytest.fixture(scope="session")
def warehouse(warehouse_env: None, landing: Path) -> Path:
    """Both landing batches and the policies loaded, and `dbt build` (models, snapshot, all dbt
    tests) passed."""
    from data_platform.ingestion.load import load
    from data_platform.ingestion.metrics import run_dbt_tool
    from data_platform.ingestion.policies import load_policies

    load(str(landing), "main")
    load(str(landing / "late"), "late")
    load_policies()
    run_dbt_tool("dbt", "build")
    return landing
