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
WORKDIR /app
USER 10001
EXPOSE 8080
CMD ["python", "-m", "ai_platform.agents.credit_mcp"]
