# The upstream image has no PostgreSQL or S3 client libraries.
FROM ghcr.io/mlflow/mlflow:v3.19.0
RUN pip install --no-cache-dir "psycopg2-binary==2.9.13" "boto3==1.43.117" \
    && useradd --uid 10001 --create-home --shell /usr/sbin/nologin mlflow
USER 10001
