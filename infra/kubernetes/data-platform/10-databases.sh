#!/bin/bash
# Runs once, on an empty data directory. Passwords reach psql through \getenv,
# never through the command line.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS rag;
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv metabase_password METABASE_DB_PASSWORD
\getenv mlflow_password MLFLOW_DB_PASSWORD
\getenv openmetadata_password OPENMETADATA_DB_PASSWORD
\getenv agents_password AGENTS_DB_PASSWORD
\getenv debezium_password DEBEZIUM_DB_PASSWORD
\getenv feast_password FEAST_DB_PASSWORD
\getenv review_password REVIEW_DB_PASSWORD
\getenv analytics_password ANALYTICS_DB_PASSWORD
CREATE ROLE airflow LOGIN PASSWORD :'airflow_password';
CREATE ROLE metabase LOGIN PASSWORD :'metabase_password';
CREATE ROLE mlflow LOGIN PASSWORD :'mlflow_password';
CREATE ROLE openmetadata LOGIN PASSWORD :'openmetadata_password';
-- Read-only MCP servers; reader_role.sql grants it credit_agents_reader later.
CREATE ROLE credit_agents LOGIN PASSWORD :'agents_password';
-- Feast's registry login owns schema feast and nothing else. Airflow applies definitions as the
-- database owner, so what the owner creates there is granted to feast as well.
CREATE ROLE feast LOGIN PASSWORD :'feast_password';
CREATE SCHEMA IF NOT EXISTS feast AUTHORIZATION feast;
ALTER DEFAULT PRIVILEGES IN SCHEMA feast GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO feast;
-- The review API and worker; writer_role.sql grants its rights once the tables exist.
CREATE ROLE credit_review LOGIN PASSWORD :'review_password';
-- The analytics API; ai_platform/analytics/schema.sql grants its rights and creates its tables.
CREATE ROLE analytics LOGIN PASSWORD :'analytics_password';
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE metabase OWNER metabase;
CREATE DATABASE mlflow OWNER mlflow;
CREATE DATABASE openmetadata OWNER openmetadata;
-- Their roles and schemas come from the upstream setup.sql (install.sh agents).
CREATE DATABASE kagent;
CREATE DATABASE substrate;
-- The simulated loan system. Its schema "record" and publication are the streaming DDL's, which
-- runs as the owner; Debezium may replicate and read what the owner creates there.
CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'debezium_password';
CREATE DATABASE homecredit;
\connect homecredit
ALTER DEFAULT PRIVILEGES GRANT USAGE ON SCHEMAS TO debezium;
ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO debezium;
SQL
