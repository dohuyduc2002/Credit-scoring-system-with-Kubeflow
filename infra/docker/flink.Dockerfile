# Flink with the PyFlink job. Build from the repository root:
#   docker build -f infra/docker/flink.Dockerfile -t docker.io/microwave1005/credit-flink-job:0.1.0 .
# Versions: versions.yaml (streaming). The Kafka connector's newest build targets Flink 2.3 and
# also runs on 2.4; its "sql" jar bundles the matching kafka-clients, so none is added.
FROM ghcr.io/astral-sh/uv:0.11.32 AS uv

FROM apache/flink:2.4.0-scala_2.12-java21
USER root
# A prebuilt CPython 3.12 and the locked packages; nothing is compiled.
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_PROJECT_ENVIRONMENT=/opt/venv UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1
COPY data_platform/streaming/flink/pyproject.toml data_platform/streaming/flink/uv.lock /opt/job-deps/
RUN uv sync --frozen --no-dev --managed-python --python 3.12 --directory /opt/job-deps

ADD --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar \
    /opt/flink/lib/
# Checkpoints and savepoints on S3.
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop \
    && cp /opt/flink/opt/flink-s3-fs-hadoop-2.4.0.jar /opt/flink/plugins/s3-fs-hadoop/

COPY data_platform/__init__.py /opt/job/data_platform/
COPY data_platform/streaming /opt/job/data_platform/streaming
ENV PYTHONPATH=/opt/job
USER flink
