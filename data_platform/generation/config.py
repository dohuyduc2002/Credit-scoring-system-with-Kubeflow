"""Generator parameters. Every injected data defect has a configurable rate."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class GeneratorConfig:
    rows: int
    seed: int = 42
    shards: int = 8
    duplicate_rate: float = 0.01
    late_rate: float = 0.02
    future_rate: float = 0.02
    null_rate: float = 0.08
    sentinel_rate: float = 0.18
    cash_loan_share: float = 0.9
    female_share: float = 0.66
    unlabelled_rate: float = 0.1
    default_rate: float = 0.08

    def __post_init__(self) -> None:
        if not 1 <= self.shards <= self.rows:
            raise ValueError("shards must be between 1 and rows")
        for name, value in vars(self).items():
            if name.endswith(("_rate", "_share")) and not 0 <= value < 1:
                raise ValueError(f"{name} must be in [0, 1)")
