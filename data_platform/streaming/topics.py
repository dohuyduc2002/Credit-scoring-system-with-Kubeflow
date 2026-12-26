"""Names the job shares with code that must not import Flink."""

from data_platform.streaming.core import KEY_COLUMNS

SOURCE_TOPICS = {table: f"homecredit.record.{table}" for table in KEY_COLUMNS}
SOURCE_GROUP = "flink-bureau-merge"
MERGED_TOPIC = "credit.bureau-merged"
APPLICATION_FEATURES_TOPIC = "credit.application-features"
# The bureau features.
FEATURES_TOPIC = "credit.bureau-features"
ALERTS_TOPIC = "credit.risk-alerts"
DLQ_TOPIC = "credit.dlq"
