"""Credit API: ``uvicorn ai_platform.inference.app:create_app --factory``."""

from __future__ import annotations

import logging
import time
import uuid
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
import psycopg
from fastapi import BackgroundTasks, FastAPI, HTTPException, Path, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg_pool import PoolTimeout

from ai_platform.inference.config import MODEL_NAME, Settings
from ai_platform.inference.schemas import (
    ByIdRequest,
    FeatureResponse,
    Prediction,
    PredictionRequest,
    PredictionResponse,
)
from ai_platform.inference.scorer import Scorer, ScorerError, ScorerUnavailable
from ai_platform.inference.store import Store
from ai_platform.inference.telemetry import Metrics, setup_tracing
from ai_platform.ml.contract import load_contract

log = logging.getLogger("credit_api")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    contract = load_contract()
    metrics = Metrics()
    client = httpx.AsyncClient(base_url=settings.scorer_url, timeout=settings.scorer_timeout)
    scorer = Scorer(client, settings.scorer_model, contract, settings.scorer_retries)
    store = Store(settings.warehouse_dsn, settings.db_timeout, contract)
    provider = None

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        # Do not block start-up on the database; readiness reports it instead.
        await store.pool.open(wait=False)
        yield
        await store.pool.close()
        await client.aclose()
        if provider:
            provider.shutdown()

    app = FastAPI(title="Credit API", lifespan=lifespan)
    if settings.otlp_endpoint:
        provider = setup_tracing(app, client, settings.otlp_endpoint)

    @app.middleware("http")
    async def record(request: Request, call_next):
        started = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            route = getattr(request.scope.get("route"), "path", "unmatched")
            metrics.requests.labels(route, request.method, status).inc()
            metrics.latency.labels(route).observe(time.perf_counter() - started)

    @app.exception_handler(RequestValidationError)
    async def invalid(_: Request, error: RequestValidationError):
        # The rejected input is not echoed: it may be personal data, and NaN is not valid JSON.
        detail = [{k: e[k] for k in ("type", "loc", "msg")} for e in error.errors()]
        return JSONResponse({"detail": detail}, status_code=422)

    def unavailable(message: str):
        async def handler(_: Request, error: Exception):
            log.warning("%s: %s", message, error)
            return JSONResponse({"detail": message}, status_code=503)

        return handler

    app.add_exception_handler(ScorerUnavailable, unavailable("scoring service unavailable"))
    app.add_exception_handler(psycopg.OperationalError, unavailable("feature store unavailable"))
    app.add_exception_handler(PoolTimeout, unavailable("feature store unavailable"))

    @app.exception_handler(ScorerError)
    async def bad_gateway(_: Request, error: ScorerError):
        log.error("%s", error)
        return JSONResponse({"detail": "scoring service error"}, status_code=502)

    async def write_log(rows: list[dict]) -> None:
        try:
            await store.log(rows)
        except Exception:  # logging must never affect a decision already returned
            metrics.log_failures.inc(len(rows))
            log.exception("could not write %d prediction log rows", len(rows))

    async def predict(
        ids: list[int | None], rows: list[dict], background: BackgroundTasks
    ) -> PredictionResponse:
        scores = await scorer.score(rows)
        predictions, records = [], []
        for sk_id_curr, row, score in zip(ids, rows, scores, strict=True):
            prediction = Prediction(
                request_id=str(uuid.uuid4()),
                sk_id_curr=sk_id_curr,
                probability_default=score.probability,
                decision="decline" if score.decline else "approve",
                model_name=MODEL_NAME,
                model_version=score.model_version,
            )
            predictions.append(prediction)
            records.append({**prediction.model_dump(), "features": row})
            metrics.predictions.labels(prediction.decision).inc()
        background.add_task(write_log, records)
        return PredictionResponse(predictions=predictions)

    async def lookup(sk_id_curr: int):
        found = await store.features(sk_id_curr)
        if found is None:
            raise HTTPException(404, "unknown applicant")
        return found

    @app.post("/v1/predictions")
    async def predictions(body: PredictionRequest, background: BackgroundTasks):
        ids = [instance.sk_id_curr for instance in body.instances]
        rows = [instance.model_dump(exclude={"sk_id_curr"}) for instance in body.instances]
        return await predict(ids, rows, background)

    @app.post("/v1/predictions/by-id")
    async def predictions_by_id(body: ByIdRequest, background: BackgroundTasks):
        _, row = await lookup(body.sk_id_curr)
        return await predict([body.sk_id_curr], [row], background)

    @app.get("/v1/features/{sk_id_curr}")
    async def features(sk_id_curr: Annotated[int, Path(gt=0, lt=2**63)]) -> FeatureResponse:
        event_timestamp, row = await lookup(sk_id_curr)
        return FeatureResponse(
            sk_id_curr=sk_id_curr, event_timestamp=event_timestamp.isoformat(), features=row
        )

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz():
        checks = {}
        for name, check in (("database", store.ping), ("scorer", scorer.ready)):
            try:
                await check()
                checks[name] = "ok"
            except (psycopg.Error, ScorerUnavailable) as error:
                log.warning("readiness %s: %s", name, error)
                checks[name] = "unavailable"
        ready = all(value == "ok" for value in checks.values())
        return JSONResponse(checks, status_code=200 if ready else 503)

    @app.get("/metrics")
    async def prometheus_metrics():
        return Response(generate_latest(metrics.registry), media_type=CONTENT_TYPE_LATEST)

    return app
