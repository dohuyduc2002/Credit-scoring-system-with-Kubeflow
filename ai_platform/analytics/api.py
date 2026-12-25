"""analytics-api: ask a question, follow the run and decide at its gates."""

import hmac
import json
import os
import uuid
from contextlib import asynccontextmanager
from typing import Annotated, Literal

import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field

from ai_platform.analytics.service import Service, build_service
from ai_platform.analytics.settings import ConfigError, require
from ai_platform.analytics.store import Conflict, NotFound


class AnalysisRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: uuid.UUID
    question: str = Field(min_length=3, max_length=1000)


class DecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    gate: Literal["clarify", "plan", "insight", "publish"]
    decision: Literal["approve", "edit", "reject"]
    ref: str = Field(min_length=64, max_length=64)
    comment: str | None = Field(default=None, max_length=2000)


def public(row: dict) -> dict:
    keys = ("analysis_id", "request_id", "question", "requested_by", "status", "stage", "gate",
            "stop_reason", "created_at", "updated_at")  # fmt: skip
    empty = {"results": {}, "validation": [], "insight": None, "passages": [], "dashboard_url": None}
    return {key: row[key] for key in keys} | (row["view"] or empty)


def create_app(service: Service, analyst_tokens: dict[str, str]) -> FastAPI:
    """`analyst_tokens` maps analyst name to token; the token, never the request body, says who decided."""
    if not analyst_tokens or any(len(token) < 16 for token in analyst_tokens.values()):
        raise ConfigError("ANALYTICS_ANALYST_TOKENS needs at least one analyst with a 16+ character token")

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        service.start()
        yield
        service.close()

    app = FastAPI(title="analytics-api", lifespan=lifespan)
    bearer = HTTPBearer(auto_error=False)

    def analyst(credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]) -> str:
        supplied = credentials.credentials.encode() if credentials else b""
        for name, token in analyst_tokens.items():
            if hmac.compare_digest(supplied, token.encode()):
                return name
        raise HTTPException(401, "missing or invalid token", {"WWW-Authenticate": "Bearer"})

    Analyst = Annotated[str, Depends(analyst)]

    @app.post("/v1/analyses", status_code=202)
    def create(request: AnalysisRequest, who: Analyst) -> dict:
        try:
            row = service.store.create(str(request.request_id), request.question, who)
        except Conflict as error:
            raise HTTPException(409, str(error)) from None
        if row["status"] == "running":
            service.submit(str(row["analysis_id"]))
        return public(row)

    @app.get("/v1/analyses/{analysis_id}")
    def read(analysis_id: uuid.UUID, who: Analyst) -> dict:
        try:
            return public(service.store.get(str(analysis_id)))
        except NotFound as error:
            raise HTTPException(404, str(error)) from None

    @app.post("/v1/analyses/{analysis_id}/decisions", status_code=202)
    def decide(analysis_id: uuid.UUID, request: DecisionRequest, who: Analyst) -> dict:
        wants_text = request.decision == "edit" or (request.gate, request.decision) == ("clarify", "approve")
        if wants_text and not (request.comment or "").strip():
            raise HTTPException(422, "this decision needs a comment")
        try:
            row, _ = service.store.decide(
                str(analysis_id), request.gate, request.decision, request.ref, request.comment, who
            )
        except NotFound as error:
            raise HTTPException(404, str(error)) from None
        except Conflict as error:
            raise HTTPException(409, str(error)) from None
        service.submit(str(analysis_id))
        return public(row)

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> dict:
        try:
            service.store.ping()
        except Exception:
            raise HTTPException(503, "database unavailable") from None
        return {"status": "ready"}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def main() -> None:
    app = create_app(build_service(), json.loads(require("ANALYTICS_ANALYST_TOKENS")))
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))


if __name__ == "__main__":
    main()
