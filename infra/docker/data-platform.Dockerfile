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
# The pinned dbt packages, installed at build time; dbt fetches them with git.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates git && rm -rf /var/lib/apt/lists/*
COPY data_platform/dbt/dbt_project.yml data_platform/dbt/packages.yml data_platform/dbt/package-lock.yml \
     data_platform/dbt/profiles.yml dbt/
RUN /opt/venv/bin/dbt deps --project-dir dbt --profiles-dir dbt

FROM python:3.12-slim
RUN useradd --uid 10001 --create-home --shell /usr/sbin/nologin app
COPY --from=build /opt/venv /opt/venv
COPY --chown=app data_platform /app/data_platform
COPY --from=build --chown=app /build/dbt/dbt_packages /app/data_platform/dbt/dbt_packages
# semantic-mcp shares the HTTP shell (auth, probes, metrics) of the other MCP servers.
COPY --chown=app ai_platform/__init__.py /app/ai_platform/
COPY --chown=app ai_platform/agents/__init__.py ai_platform/agents/server.py ai_platform/agents/settings.py /app/ai_platform/agents/
# load-policies reads the policy corpus with the retrieval chunker.
COPY --chown=app ai_platform/agents/rag/__init__.py ai_platform/agents/rag/chunking.py /app/ai_platform/agents/rag/
COPY --chown=app ai_platform/agents/rag/corpus /app/ai_platform/agents/rag/corpus
COPY --chown=app infra/docker/seed.py /app/seed.py
ENV PATH=/opt/venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1
WORKDIR /app
USER 10001
CMD ["python", "-m", "data_platform.ingestion", "--help"]
