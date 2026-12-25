# Build from the repository root: docker build -f ai_platform/analytics/Dockerfile -t credit-analytics:1.0.0 .
FROM python:3.12-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /usr/local/bin/uv
WORKDIR /app
COPY ai_platform/analytics/pyproject.toml ai_platform/analytics/uv.lock ./
RUN UV_PROJECT_ENVIRONMENT=/opt/venv uv sync --frozen --no-dev --compile-bytecode

FROM python:3.12-slim
ENV PATH=/opt/venv/bin:$PATH PYTHONPATH=/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app
COPY --from=build /opt/venv /opt/venv
COPY ai_platform/__init__.py /app/ai_platform/
COPY ai_platform/analytics /app/ai_platform/analytics
# The dashboard publisher has one definition, owned by the data platform (standard library and pyyaml).
COPY data_platform/__init__.py /app/data_platform/
COPY data_platform/bi/__init__.py /app/data_platform/bi/
COPY data_platform/bi/metabase/__init__.py data_platform/bi/metabase/provision.py /app/data_platform/bi/metabase/
WORKDIR /app
USER 10001
EXPOSE 8080
CMD ["python", "-m", "ai_platform.analytics.api"]
