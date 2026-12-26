# The KServe predictor, and with `python -m ai_platform.serving.transformer` its transformer.
# Build from the repository root:
#   docker build -f ai_platform/serving/Dockerfile .
FROM ghcr.io/astral-sh/uv:0.11.32 AS uv

FROM python:3.12-slim AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY ai_platform/serving/pyproject.toml ai_platform/serving/uv.lock ./
RUN uv sync --frozen --no-dev

FROM python:3.12-slim
# libgomp: OpenMP runtime of xgboost and lightgbm.
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY ai_platform/__init__.py ai_platform/
COPY ai_platform/features/__init__.py ai_platform/features/names.py ai_platform/features/online.py ai_platform/features/
COPY ai_platform/ml/__init__.py ai_platform/ml/contract.py ai_platform/ml/features.py ai_platform/ml/
COPY ai_platform/serving/ ai_platform/serving/
COPY data_platform/contracts/gold_feat_applicant_credit.yml data_platform/contracts/
ENV PATH=/opt/venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1 MLFLOW_DISABLE_TELEMETRY=true
USER 10001
EXPOSE 8080
ENTRYPOINT ["python", "-m", "ai_platform.serving"]
CMD ["--model_name=credit-scorer"]
