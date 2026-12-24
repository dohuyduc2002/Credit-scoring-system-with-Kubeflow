"""YAML data contracts of the gold layer."""

from __future__ import annotations

from pathlib import Path

import yaml

CONTRACT_DIR = Path(__file__).parent
FEATURE_CONTRACT = CONTRACT_DIR / "gold_feat_applicant_credit.yml"


def load_contract(path: Path) -> dict:
    return yaml.safe_load(path.read_text())


def all_contracts() -> list[dict]:
    return [load_contract(path) for path in sorted(CONTRACT_DIR.glob("*.yml"))]
