"""credit-review-api: analysts request reviews, read them and record their own decision."""

import hmac
import json
import os
import uuid
from typing import Annotated, Literal

import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field

from ai_platform.agents.review.config import build_service
from ai_platform.agents.review.evidence import ApplicantNotFound, ToolsUnavailable
from ai_platform.agents.review.service import IdempotencyConflict, ReviewService
from ai_platform.agents.settings import ConfigError, require


class ReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: uuid.UUID
    sk_id_curr: int = Field(gt=0)
    question: str | None = Field(default=None, min_length=1, max_length=1000)


class DecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: Literal["approve", "decline"]
    comment: str | None = Field(default=None, max_length=2000)


def create_app(service: ReviewService, analyst_tokens: dict[str, str]) -> FastAPI:
    """`analyst_tokens` maps analyst name to token; the token, never the request body, says who decided."""
    if not analyst_tokens or any(len(token) < 16 for token in analyst_tokens.values()):
        raise ConfigError("REVIEW_ANALYST_TOKENS needs at least one analyst with a 16+ character token")
    app = FastAPI(title="credit-review-api")
    bearer = HTTPBearer(auto_error=False)

    def analyst(credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]) -> str:
        supplied = credentials.credentials.encode() if credentials else b""
        for name, token in analyst_tokens.items():
            if hmac.compare_digest(supplied, token.encode()):
                return name
        raise HTTPException(401, "missing or invalid token", {"WWW-Authenticate": "Bearer"})

    Analyst = Annotated[str, Depends(analyst)]

    @app.post("/v1/reviews", status_code=201)
    def create(request: ReviewRequest, who: Analyst, response: Response) -> dict:
        question = f"Review the credit application of applicant sk_id_curr {request.sk_id_curr}."
        if request.question:
            question += f" Analyst question: {request.question}"
        try:
            row, produced = service.review("api", str(request.request_id), request.sk_id_curr, question, who)
        except ApplicantNotFound as error:
            raise HTTPException(404, str(error)) from None
        except IdempotencyConflict as error:
            raise HTTPException(409, str(error)) from None
        except ToolsUnavailable:
            raise HTTPException(503, "evidence is unavailable; retry with the same request_id") from None
        if not produced:
            response.status_code = 200
        return row

    @app.get("/v1/reviews/{review_id}")
    def read(review_id: uuid.UUID, who: Analyst) -> dict:
        row = service.store.get(review_id)
        if row is None:
            raise HTTPException(404, "no such review")
        return row

    @app.post("/v1/reviews/{review_id}/decision")
    def decide(review_id: uuid.UUID, request: DecisionRequest, who: Analyst) -> dict:
        row = service.store.decide(review_id, request.decision, who, request.comment)
        if row:
            return row
        current = service.store.get(review_id)
        if current is None:
            raise HTTPException(404, "no such review")
        if (current["final_decision"], current["decided_by"]) == (request.decision, who):
            return current
        reason = "already decided" if current["final_decision"] else "still being processed"
        raise HTTPException(409, f"the review is {reason}")

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> dict:
        try:
            service.store.get(uuid.UUID(int=0))
        except Exception:
            raise HTTPException(503, "database unavailable") from None
        return {"status": "ready"}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def main() -> None:
    app = create_app(build_service(), json.loads(require("REVIEW_ANALYST_TOKENS")))
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))


if __name__ == "__main__":
    main()
