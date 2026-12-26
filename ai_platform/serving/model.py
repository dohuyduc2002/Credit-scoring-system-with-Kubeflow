"""V2 (Open Inference Protocol) predictor around the logged MLflow sklearn pipeline."""

from __future__ import annotations

import os
import uuid

import kserve
import mlflow
import numpy as np
from kserve import InferOutput, InferRequest, InferResponse
from kserve.errors import InvalidInput
from mlflow.models import Model as MLflowModel
from mlflow.tracking import MlflowClient
from opentelemetry import propagate
from opentelemetry.trace import SpanKind

from ai_platform.ml.contract import FeatureContract
from ai_platform.serving.telemetry import span

MAX_ROWS = 1000


def resolve_model(model_uri: str) -> tuple[str, str]:
    """Local model directory and version for a path or ``models:/name@alias|/version``."""
    version = os.getenv("MODEL_VERSION")
    if model_uri.startswith("models:/"):
        reference = model_uri.removeprefix("models:/")
        client = MlflowClient()
        if "@" in reference:
            name, alias = reference.split("@", 1)
            found = client.get_model_version_by_alias(name, alias)
        else:
            name, number = reference.rsplit("/", 1)
            found = client.get_model_version(name, number)
        version = str(found.version)
        # Download by number so a concurrent promotion cannot change what gets loaded.
        model_uri = f"models:/{name}/{version}"
    if not os.path.isdir(model_uri):
        model_uri = mlflow.artifacts.download_artifacts(artifact_uri=model_uri)
    return model_uri, version or MLflowModel.load(model_uri).model_uuid


class CreditScorer(kserve.Model):
    def __init__(self, name: str, model_uri: str, contract: FeatureContract) -> None:
        super().__init__(name)
        self.model_uri = model_uri
        self.contract = contract

    def load(self) -> bool:
        path, self.version = resolve_model(self.model_uri)
        self.threshold = float(MLflowModel.load(path).metadata["decision_threshold"])
        self.pipeline = mlflow.sklearn.load_model(path)
        self.ready = True
        return self.ready

    def _columns(self, request: InferRequest) -> dict[str, np.ndarray]:
        names = [tensor.name for tensor in request.inputs]
        expected = set(self.contract.features)
        if len(names) != len(set(names)) or set(names) != expected:
            raise InvalidInput(
                f"inputs must be one tensor per feature; missing {sorted(expected - set(names))}, "
                f"unexpected {sorted(set(names) - expected)}"
            )
        columns = {}
        rows = None
        for tensor in request.inputs:
            numeric = tensor.name in self.contract.numeric
            if numeric == (tensor.datatype == "BYTES"):
                kind = "numeric" if numeric else "BYTES"
                raise InvalidInput(f"tensor {tensor.name} must be {kind}")
            data = tensor.data
            if len(tensor.shape) != 1 or not isinstance(data, list) or len(data) != tensor.shape[0]:
                raise InvalidInput(f"tensor {tensor.name} must be one-dimensional and match shape")
            rows = tensor.shape[0] if rows is None else rows
            if tensor.shape[0] != rows:
                raise InvalidInput("all tensors must have the same length")
            if numeric:
                if any(isinstance(v, (str, bool)) for v in data):
                    raise InvalidInput(f"tensor {tensor.name} holds non-numeric values")
                try:
                    values = np.array(data, dtype=np.float64)  # null becomes NaN
                except (TypeError, ValueError) as error:
                    raise InvalidInput(f"tensor {tensor.name}: {error}") from error
                if np.isinf(values).any():
                    raise InvalidInput(f"tensor {tensor.name} holds infinite values")
            else:
                if any(v is not None and not isinstance(v, str) for v in data):
                    raise InvalidInput(f"tensor {tensor.name} must hold strings or null")
                values = np.array(data, dtype=object)
            columns[tensor.name] = values
        if not rows or rows > MAX_ROWS:
            raise InvalidInput(f"batch size must be between 1 and {MAX_ROWS}")
        return columns

    def predict(self, payload: InferRequest, headers=None, response_headers=None) -> InferResponse:
        context = propagate.extract(headers or {})
        with span("model.predict", context=context, kind=SpanKind.SERVER) as current:
            current.set_attribute("credit.model_version", self.version)
            return self._score(payload)

    def _score(self, payload: InferRequest) -> InferResponse:
        if not isinstance(payload, InferRequest):
            raise InvalidInput("only the V2 inference protocol is supported")
        columns = self._columns(payload)
        frame = self.contract.frame([dict(zip(columns, row)) for row in zip(*columns.values())])
        probability = self.pipeline.predict_proba(frame)[:, 1].astype(np.float64)
        decision = (probability >= self.threshold).astype(np.int64)
        outputs = [
            InferOutput("probability_default", [len(frame)], "FP64", probability.tolist()),
            InferOutput("decision", [len(frame)], "INT64", decision.tolist()),
        ]
        # The version is repeated in the parameters: KServe's REST client, which the transformer
        # uses, drops model_version from the answer it parses.
        return InferResponse(
            payload.id or str(uuid.uuid4()),
            self.name,
            outputs,
            model_version=self.version,
            parameters={"model_version": self.version},
        )
