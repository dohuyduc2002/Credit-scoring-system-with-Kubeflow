# Feature store: servers, apply and materialize. Build from the repository root:
#   docker build -f ai_platform/features/Dockerfile -t docker.io/microwave1005/credit-features:0.1.0 .
FROM ghcr.io/astral-sh/uv:0.11.32 AS uv

FROM python:3.12-slim AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY ai_platform/features/pyproject.toml ai_platform/features/uv.lock ./
RUN uv sync --frozen --no-dev

FROM python:3.12-slim
COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY ai_platform/__init__.py ai_platform/
COPY ai_platform/ml/__init__.py ai_platform/ml/contract.py ai_platform/ml/
COPY ai_platform/features/ ai_platform/features/
COPY data_platform/contracts/gold_feat_applicant_credit.yml data_platform/contracts/
ENV PATH=/opt/venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1 FEAST_USAGE=False HOME=/tmp
USER 10001
EXPOSE 6566
ENTRYPOINT ["python", "-m", "ai_platform.features"]
CMD ["serve"]
