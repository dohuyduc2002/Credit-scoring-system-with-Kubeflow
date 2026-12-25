#!/usr/bin/env bash
# Runs the orchestration, compose-stack, Metabase and OpenMetadata tests from the committed lock files.
# Usage (from the repository root): data_platform/orchestration/test.sh
# Needs: uv, PostgreSQL server binaries with pgvector (initdb), the docker CLI (no daemon), and a
# ClickHouse binary of the version in versions.yaml (on PATH, or CLICKHOUSE_BIN=<path>), and redis-server.
# CREDIT_VENVS=<dir> puts the virtualenvs outside the checkout (default: each project's .venv).
set -euo pipefail
cd "$(dirname "$0")/../.."

venv() { echo "${CREDIT_VENVS:+$CREDIT_VENVS/$1}" | grep . || echo "$PWD/$2/.venv"; }
sync() { UV_PROJECT_ENVIRONMENT="$(venv "$1" "$2")" uv sync --frozen --quiet --project "$2"; }

sync data data_platform
sync agents ai_platform/agents
sync ml ai_platform/ml
sync om data_platform/metadata
sync features ai_platform/features
sync orchestration data_platform/orchestration

DATA_PYTHON="$(venv data data_platform)/bin/python"
AGENTS_PYTHON="$(venv agents ai_platform/agents)/bin/python"
ML_PYTHON="$(venv ml ai_platform/ml)/bin/python"
FEATURES_PYTHON="$(venv features ai_platform/features)/bin/python"
export DATA_PYTHON AGENTS_PYTHON ML_PYTHON FEATURES_PYTHON

(cd data_platform/orchestration &&
  "$(venv orchestration data_platform/orchestration)/bin/python" -m pytest -q -p no:cacheprovider "$@")
(cd data_platform/metadata && "$(venv om data_platform/metadata)/bin/python" -m pytest -q -p no:cacheprovider)
