# Strimzi's Kafka Connect with three plugins: Debezium PostgreSQL, the ClickHouse sink and the
# Confluent Avro converter. Build from the repository root:
#   docker build -f infra/docker/kafka-connect.Dockerfile -t docker.io/microwave1005/credit-kafka-connect:0.1.0 .
FROM confluentinc/cp-kafka-connect:8.3.2 AS confluent

FROM alpine:3.23 AS plugins
WORKDIR /plugins
ADD https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/3.8.0.Final/debezium-connector-postgres-3.8.0.Final-plugin.tar.gz /tmp/debezium.tar.gz
ADD https://github.com/ClickHouse/clickhouse-kafka-connect/releases/download/v1.7.0/clickhouse-kafka-connect-v1.7.0.zip /tmp/clickhouse.zip
RUN tar -xzf /tmp/debezium.tar.gz && unzip -q /tmp/clickhouse.zip -d clickhouse
COPY --from=confluent /usr/share/java/kafka-serde-tools /plugins/avro-converter

FROM quay.io/strimzi/kafka:1.4.0-kafka-4.3.1
USER root
COPY --from=plugins /plugins /opt/kafka/plugins
USER 1001
