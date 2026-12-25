#!/usr/bin/env bash
# The end-to-end chain across components, each run from its own committed lock file.
# Usage (from the repository root): tests/integration/test.sh [pytest arguments]
# Needs: uv, Java 17+, PostgreSQL server binaries with pgvector, redis-server, ClickHouse
# (on PATH or CLICKHOUSE_BINARY), agentgateway (on PATH or AGENTGATEWAY_BIN) and Apache Kafka
# (KAFKA_HOME). CREDIT_VENVS=<dir> puts the virtualenvs outside the checkout.
set -euo pipefail
cd "$(dirname "$0")/../.."

sync() { # <variable> <name> <project directory>
  local venv=${CREDIT_VENVS:+$CREDIT_VENVS/$2}
  venv=${venv:-$PWD/$3/.venv}
  UV_PROJECT_ENVIRONMENT=$venv uv sync --frozen --quiet --project "$3"
  export "$1=$venv/bin/python"
}

sync DATA_PYTHON data data_platform
sync ML_PYTHON ml ai_platform/ml
sync SERVING_PYTHON serving ai_platform/serving
sync API_PYTHON inference ai_platform/inference
sync FEATURES_PYTHON features ai_platform/features
sync STREAMING_PYTHON streaming data_platform/streaming
sync AGENTS_PYTHON agents ai_platform/agents
sync TEST_PYTHON integration tests/integration

exec "$TEST_PYTHON" -m pytest -c tests/integration/pytest.ini --rootdir=. tests/integration "$@"
