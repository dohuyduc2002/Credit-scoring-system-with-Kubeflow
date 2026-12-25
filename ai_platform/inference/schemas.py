"""Request and response models; the feature fields are generated from the contract."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, create_model

from ai_platform.ml.contract import load_contract

MAX_INSTANCES = 100
ApplicantId = Annotated[int, Field(strict=True, gt=0, lt=2**63)]
Number = Annotated[float, Field(strict=True, allow_inf_nan=False)]
Text = Annotated[str, Field(strict=True, max_length=100)]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _feature_fields() -> dict:
    """Nullable features may be omitted or null; the others are required."""
    contract = load_contract()
    fields = {}
    for column in contract.columns:
        if column.role not in ("numeric", "categorical"):
            continue
        kind = Number if column.role == "numeric" else Text
        fields[column.name] = (kind | None, None) if column.nullable else (kind, ...)
    return fields


Instance = create_model(
    "Instance", __base__=_Strict, sk_id_curr=(ApplicantId | None, None), **_feature_fields()
)


class PredictionRequest(_Strict):
    instances: list[Instance] = Field(min_length=1, max_length=MAX_INSTANCES)


class ByIdRequest(_Strict):
    sk_id_curr: ApplicantId


class Prediction(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    request_id: str
    sk_id_curr: int | None
    probability_default: float
    decision: Literal["approve", "decline"]
    model_name: str
    model_version: str


class PredictionResponse(BaseModel):
    predictions: list[Prediction]


class FeatureResponse(BaseModel):
    sk_id_curr: int
    event_timestamp: str
    features: dict[str, float | str | None]
    # Where the six bureau features came from; "stream" means newer than the batch row.
    bureau_source: Literal["batch", "stream"]
