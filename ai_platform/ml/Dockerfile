# Pipeline components, pipeline submission, promotion and drift monitoring.
# Build from the repository root:
#   docker build -f ai_platform/ml/Dockerfile --build-arg GIT_SHA=$(git rev-parse HEAD) .
FROM ghcr.io/astral-sh/uv:0.11.32 AS uv

FROM python:3.12-slim AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY ai_platform/ml/pyproject.toml ai_platform/ml/uv.lock ./
RUN uv sync --frozen --no-dev

FROM python:3.12-slim
# libgomp: OpenMP runtime of xgboost and lightgbm.
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY ai_platform/__init__.py ai_platform/
COPY ai_platform/ml/ ai_platform/ml/
COPY data_platform/contracts/gold_feat_applicant_credit.yml data_platform/contracts/
ARG GIT_SHA=unknown
ENV PATH=/opt/venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1 MLFLOW_DISABLE_TELEMETRY=true \
    MPLCONFIGDIR=/tmp/matplotlib GIT_SHA=$GIT_SHA
USER 10001
