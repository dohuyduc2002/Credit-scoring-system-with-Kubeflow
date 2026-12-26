# Build from the repository root: docker build -f ai_platform/agents/Dockerfile -t credit-agents:1.0.0 .
FROM python:3.12-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /usr/local/bin/uv
WORKDIR /app
COPY ai_platform/agents/pyproject.toml ai_platform/agents/uv.lock ./
RUN UV_PROJECT_ENVIRONMENT=/opt/venv uv sync --frozen --no-dev --compile-bytecode

FROM python:3.12-slim
ENV PATH=/opt/venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app
COPY --from=build /opt/venv /opt/venv
COPY ai_platform/agents /app/ai_platform/agents
# The online store's names and row assembly, and the feature contract they are read with.
COPY ai_platform/features/__init__.py ai_platform/features/names.py ai_platform/features/online.py /app/ai_platform/features/
COPY ai_platform/ml/__init__.py ai_platform/ml/contract.py /app/ai_platform/ml/
COPY data_platform/contracts/gold_feat_applicant_credit.yml /app/data_platform/contracts/
# The Kafka wire format and schemas have one definition, owned by the streaming jobs.
COPY data_platform/__init__.py /app/data_platform/
COPY data_platform/streaming/__init__.py data_platform/streaming/codec.py /app/data_platform/streaming/
COPY data_platform/streaming/schemas /app/data_platform/streaming/schemas
WORKDIR /app
USER 10001
EXPOSE 8080
CMD ["python", "-m", "ai_platform.agents.credit_mcp"]
