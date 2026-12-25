# Airflow with the DAGs and one virtualenv per component, so their dependencies never mix with
# Airflow's. Build from the repository root:
#   docker build -f infra/docker/airflow.Dockerfile -t docker.io/microwave1005/credit-airflow:0.1.0 .
FROM ghcr.io/astral-sh/uv:0.11.32 AS uv

FROM apache/airflow:3.4.1-python3.12 AS venvs
COPY --from=uv /uv /usr/local/bin/uv
USER root
RUN install -d -o airflow -g 0 /opt/venvs \
    && apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
USER airflow
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1
COPY data_platform/pyproject.toml data_platform/uv.lock /tmp/data/
COPY ai_platform/ml/pyproject.toml ai_platform/ml/uv.lock /tmp/ml/
COPY ai_platform/agents/pyproject.toml ai_platform/agents/uv.lock /tmp/agents/
COPY data_platform/metadata/pyproject.toml data_platform/metadata/uv.lock /tmp/om/
COPY ai_platform/features/pyproject.toml ai_platform/features/uv.lock /tmp/features/
# data includes dbt and MetricFlow; it is also the dbt interpreter that Cosmos calls.
RUN for component in data ml agents om features; do \
        UV_PROJECT_ENVIRONMENT=/opt/venvs/$component \
        uv sync --frozen --no-dev --python "$(command -v python)" --project /tmp/$component || exit 1; \
    done
# The pinned dbt packages, installed at build time and never by a task.
COPY --chown=airflow:0 data_platform/dbt/dbt_project.yml data_platform/dbt/packages.yml \
     data_platform/dbt/package-lock.yml data_platform/dbt/profiles.yml /tmp/dbt/
RUN /opt/venvs/data/bin/dbt deps --project-dir /tmp/dbt --profiles-dir /tmp/dbt

FROM apache/airflow:3.4.1-python3.12
USER root
# libgomp: OpenMP runtime of xgboost and lightgbm.
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
USER airflow
RUN pip install --no-cache-dir "apache-airflow==3.4.1" "astronomer-cosmos==1.16.1" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"
COPY --from=venvs /opt/venvs /opt/venvs
# Owned by airflow because dbt writes target/ and logs/ inside its project.
COPY --chown=airflow:0 data_platform /opt/credit/data_platform
COPY --chown=airflow:0 ai_platform /opt/credit/ai_platform
COPY --from=venvs --chown=airflow:0 /tmp/dbt/dbt_packages /opt/credit/data_platform/dbt/dbt_packages
RUN cd /opt/credit/data_platform/dbt && DBT_PROFILES_DIR=. /opt/venvs/data/bin/dbt parse
ENV AIRFLOW__CORE__DAGS_FOLDER=/opt/credit/data_platform/orchestration/airflow/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    EMBEDDINGS_BACKEND=hashing \
    FEAST_USAGE=False \
    SCARF_ANALYTICS=false \
    DO_NOT_TRACK=1
