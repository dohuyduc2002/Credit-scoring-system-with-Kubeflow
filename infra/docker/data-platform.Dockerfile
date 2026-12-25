# The data platform CLIs (generation, ingestion, dbt, MetricFlow, Metabase provisioner) and semantic-mcp.
# Build from the repository root:
#   docker build -f infra/docker/data-platform.Dockerfile -t docker.io/microwave1005/credit-data-platform:0.1.0 .
FROM ghcr.io/astral-sh/uv:0.11.32 AS uv

FROM python:3.12-slim AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY data_platform/pyproject.toml data_platform/uv.lock ./
RUN uv sync --frozen --no-dev

FROM python:3.12-slim
RUN useradd --uid 10001 --create-home --shell /usr/sbin/nologin app
COPY --from=build /opt/venv /opt/venv
COPY --chown=app data_platform /app/data_platform
# semantic-mcp shares the HTTP shell (auth, probes, metrics) of the other MCP servers.
COPY --chown=app ai_platform/__init__.py /app/ai_platform/
COPY --chown=app ai_platform/agents/__init__.py ai_platform/agents/server.py ai_platform/agents/settings.py /app/ai_platform/agents/
COPY --chown=app infra/docker/seed.py /app/seed.py
ENV PATH=/opt/venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1
WORKDIR /app
USER 10001
CMD ["python", "-m", "data_platform.ingestion", "--help"]
