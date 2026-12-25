-- Runs once, on the first start of an empty data directory.
CREATE DATABASE airflow;
CREATE DATABASE mlflow;
CREATE DATABASE metabase;
CREATE DATABASE openmetadata_db;
-- In the application database (POSTGRES_DB).
CREATE EXTENSION IF NOT EXISTS vector;
-- Feast SQL registry.
CREATE SCHEMA IF NOT EXISTS feast;
-- The simulated loan system (streaming profile): the source DDL creates schema "record" and the
-- publication as the owner; Debezium may replicate and read what the owner creates.
\getenv debezium_password DEBEZIUM_DB_PASSWORD
CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'debezium_password';
CREATE DATABASE homecredit;
\connect homecredit
ALTER DEFAULT PRIVILEGES GRANT USAGE ON SCHEMAS TO debezium;
ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO debezium;
