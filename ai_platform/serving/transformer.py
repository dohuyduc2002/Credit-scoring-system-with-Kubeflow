"""KServe transformer of the credit-scorer InferenceService, the only scoring interface.

``python -m ai_platform.serving.transformer --model_name credit-scorer --predictor_host <host>``
(KServe adds both arguments). A caller names applicants:

    POST /v1/models/credit-scorer:predict  {"instances": [{"sk_id_curr": 100001}]}

The model's input comes from the Feast online store, which the stream fills, the score from the
predictor, and every decision is written to ops.prediction_log with the features it was based on.
"""

from __future__ import annotations

import argparse
import asyncio
import contextvars
import logging
import os
import time
import uuid
from typing import Literal, TypedDict

import httpx
from kserve import InferInput, InferRequest, InferResponse, Model, ModelServer, model_server
from kserve.errors import InferenceError, InvalidInput, ServerNotReady
from kserve.model import InferenceVerb, append_forwardable_headers
from kserve.predictor_config import PredictorConfig
from opentelemetry import propagate
from opentelemetry.trace import SpanKind
from prometheus_client import Counter, Histogram

from ai_platform.features import online
from ai_platform.ml.contract import FeatureContract, load_contract
from ai_platform.serving.store import PredictionLog, app_db_dsn
from ai_platform.serving.telemetry import setup_tracing, span

MODEL_NAME = "credit-underwriting"  # the registered model the predictor serves
MAX_INSTANCES = 100
FEAST_SERVER_URL = "http://feast-server.data-platform:6566"
# The predictor or the gateway in front of it: worth retrying by the caller.
UNAVAILABLE_STATUSES = frozenset({429, 502, 503, 504})

REQUESTS = Counter("credit_scorer_requests_total", "Prediction requests by HTTP status", ["status"])
SECONDS = Histogram("credit_scorer_request_seconds", "Time to answer a prediction request")
PREDICTIONS = Counter("credit_scorer_predictions_total", "Predictions", ["decision"])
LOG_FAILURES = Counter(
    "credit_scorer_prediction_log_failures_total",
    "Predictions that could not be written to ops.prediction_log",
)

log = logging.getLogger("credit_transformer")

# The applicants of the request being answered and the features they were scored on.
_scored: contextvars.ContextVar[tuple[list[int], list[dict]]] = contextvars.ContextVar("scored")


class Prediction(TypedDict):
    request_id: str
    sk_id_curr: int
    probability_default: float
    decision: Literal["approve", "decline"]
    model_name: str
    model_version: str


def applicants(payload: object) -> list[int]:
    """The ids of ``{"instances": [{"sk_id_curr": id}, ...]}``; nothing else is accepted.

    In particular no feature values: the model only scores what the feature store holds.
    """
    instances = payload.get("instances") if isinstance(payload, dict) else None
    if (
        not isinstance(instances, list)
        or payload.keys() != {"instances"}
        or not 1 <= len(instances) <= MAX_INSTANCES
    ):
        raise InvalidInput(
            f'send {{"instances": [{{"sk_id_curr": <id>}}]}} with 1 to {MAX_INSTANCES} applicants '
            "to :predict"
        )
    found = []
    for position, instance in enumerate(instances):
        valid = isinstance(instance, dict) and instance.keys() == {"sk_id_curr"}
        value = instance["sk_id_curr"] if valid else None
        if type(value) is not int or not 0 < value < 2**63:
            expected = '{"sk_id_curr": <positive integer>}'
            raise InvalidInput(f"instances[{position}] must be {expected}")
        found.append(value)
    return found


class CreditTransformer(Model):
    def __init__(
        self,
        name: str,
        contract: FeatureContract,
        feast: httpx.AsyncClient,
        prediction_log: PredictionLog,
    ) -> None:
        super().__init__(name)
        self.contract = contract
        self.zero_when_missing = frozenset(c.name for c in contract.columns if not c.nullable)
        self.feast = feast
        self.prediction_log = prediction_log
        self.writes: set[asyncio.Task] = set()
        self.ready = True

    async def __call__(self, body, headers=None, verb=InferenceVerb.PREDICT):
        started = time.perf_counter()
        status = 500
        context = propagate.extract(headers or {})
        try:
            with span("predict", context=context, kind=SpanKind.SERVER):
                response = await super().__call__(body, headers, verb)
            status = 200
            return response
        except InvalidInput:
            status = 400
            raise
        except ServerNotReady:
            status = 503
            raise
        finally:
            REQUESTS.labels(status).inc()
            SECONDS.observe(time.perf_counter() - started)

    async def preprocess(self, payload, headers=None) -> InferRequest:
        ids = applicants(payload)
        with span("feature_fetch", kind=SpanKind.CLIENT) as current:
            current.set_attribute("credit.applicants", len(ids))
            rows = await asyncio.gather(*(self._features(sk_id_curr) for sk_id_curr in ids))
        if None in rows:
            raise InvalidInput(
                f"instances[{rows.index(None)}]: unknown applicant, its application has not "
                "reached the feature store"
            )
        _scored.set((ids, rows))
        return InferRequest(
            model_name=self.name,
            infer_inputs=[
                InferInput(
                    name,
                    [len(rows)],
                    "FP64" if name in self.contract.numeric else "BYTES",
                    data=[row[name] for row in rows],
                )
                for name in self.contract.features
            ],
        )

    async def _features(self, sk_id_curr: int) -> dict | None:
        headers: dict[str, str] = {}
        propagate.inject(headers)
        try:
            response = await self.feast.post(
                "/get-online-features", json=online.request_body(sk_id_curr), headers=headers
            )
            response.raise_for_status()
            found = online.assemble(response.json(), self.contract.numeric, self.zero_when_missing)
        except (httpx.HTTPError, KeyError, IndexError, TypeError, ValueError) as error:
            log.warning("feature server: %s", type(error).__name__)
            raise ServerNotReady("the feature store is unavailable") from error
        return None if found is None else found.values

    async def predict(self, payload, headers=None, response_headers=None) -> InferResponse:
        """KServe's predictor client, with the trace context its own header allow-list drops."""
        with span("predictor.infer", kind=SpanKind.CLIENT):
            outgoing = append_forwardable_headers(headers)
            propagate.inject(outgoing)
            try:
                return await self._http_client.infer(
                    self.predictor_config.predictor_base_url,
                    model_name=self.name,
                    data=payload,
                    headers=outgoing,
                )
            except httpx.TransportError as error:  # includes timeouts
                raise ServerNotReady("the scorer is unavailable") from error
            except httpx.HTTPStatusError as error:
                if error.response.status_code in UNAVAILABLE_STATUSES:
                    raise ServerNotReady("the scorer is unavailable") from error
                raise InferenceError("the scorer refused the request") from error
            except (KeyError, TypeError, ValueError) as error:
                raise InferenceError("the scorer's answer does not match the contract") from error

    async def postprocess(self, result: InferResponse, headers=None, response_headers=None) -> dict:
        ids, rows = _scored.get()
        try:
            outputs = {output.name: output.data for output in result.outputs}
            scored = list(
                zip(ids, rows, outputs["probability_default"], outputs["decision"], strict=True)
            )
            version = str(result.parameters["model_version"])
        except (KeyError, TypeError, ValueError) as error:
            raise InferenceError("the scorer's answer does not match the contract") from error
        predictions: list[Prediction] = []
        records = []
        for sk_id_curr, row, probability, decision in scored:
            prediction = Prediction(
                request_id=str(uuid.uuid4()),
                sk_id_curr=sk_id_curr,
                probability_default=float(probability),
                decision="decline" if decision == 1 else "approve",
                model_name=MODEL_NAME,
                model_version=version,
            )
            predictions.append(prediction)
            records.append({**prediction, "features": row})
            PREDICTIONS.labels(prediction["decision"]).inc()
        # The decision is already made: writing it down neither delays nor fails the answer.
        task = asyncio.create_task(self._write(records))
        self.writes.add(task)
        task.add_done_callback(self.writes.discard)
        return {"predictions": predictions}

    async def _write(self, records: list[dict]) -> None:
        try:
            await self.prediction_log.write(records)
        except Exception as error:  # the message of a database error may quote the row
            LOG_FAILURES.inc(len(records))
            log.error(
                "could not write %d prediction log rows: %s", len(records), type(error).__name__
            )


def main() -> None:
    parser = argparse.ArgumentParser(parents=[model_server.parser], conflict_handler="resolve")
    args, _ = parser.parse_known_args()
    if not args.predictor_host:
        parser.error("--predictor_host is required")
    setup_tracing("credit-scorer-transformer")
    model = CreditTransformer(
        args.model_name,
        load_contract(),
        httpx.AsyncClient(
            base_url=os.getenv("FEAST_SERVER_URL", FEAST_SERVER_URL),
            timeout=float(os.getenv("FEATURE_TIMEOUT_SECONDS", "1")),
        ),
        PredictionLog(app_db_dsn(), float(os.getenv("DB_TIMEOUT_SECONDS", "2"))),
    )
    predictor = PredictorConfig(
        predictor_host=args.predictor_host,
        predictor_protocol="v2",  # the only protocol the predictor speaks
        predictor_use_ssl=args.predictor_use_ssl,
        predictor_request_timeout_seconds=args.predictor_request_timeout_seconds,
    )
    ModelServer(enable_grpc=False, predictor_config=predictor).start([model])


if __name__ == "__main__":
    main()
