"""credit-review-worker: one review per message on credit.risk-alerts.

Delivery is at least once. An offset is committed only after the review is stored or the record is on the
dead-letter topic; reviews are idempotent by alert_id. A database outage stops the worker without
committing, so nothing is lost and Kubernetes restarts it.
"""

import logging
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from confluent_kafka import Consumer, KafkaException, Message, Producer
from data_platform.streaming.codec import DecodeError, Registry
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from psycopg_pool import PoolTimeout

from ai_platform.agents.review.config import build_service
from ai_platform.agents.review.evidence import ApplicantNotFound, ToolsUnavailable
from ai_platform.agents.review.service import ReviewService
from ai_platform.agents.settings import require

log = logging.getLogger("credit_review_worker")

DEAD_LETTERS = Counter("credit_review_dead_letters_total", "Alerts sent to the dead-letter topic", ["reason"])
RULES = frozenset({"new_overdue", "severe_delinquency"})
STALL_SECONDS = 600


class BadRecord(Exception):
    pass


def parse_alert(record: dict) -> dict:
    try:
        alert = {
            "alert_id": str(record["alert_id"]),
            "sk_id_curr": int(record["sk_id_curr"]),
            "rule": record["rule"],
            "observed_value": float(record["observed_value"]),
            "threshold": float(record["threshold"]),
            "event_timestamp": record["event_timestamp"].isoformat(),
        }
    except (KeyError, TypeError, ValueError, AttributeError) as error:
        raise BadRecord("the record is not a risk alert") from error
    if alert["rule"] not in RULES or not alert["alert_id"]:
        raise BadRecord("unknown alert rule or empty alert_id")
    return alert


class Worker:
    def __init__(
        self,
        service: ReviewService,
        consumer: Consumer,
        producer: Producer,
        registry: Registry,
        dead_letter_topic: str,
        attempts: int = 3,
        backoff: float = 2.0,
    ) -> None:
        self.service = service
        self.consumer = consumer
        self.producer = producer
        self.registry = registry
        self.dead_letter_topic = dead_letter_topic
        self.attempts = attempts
        self.backoff = backoff
        self.stopping = threading.Event()
        self.last_progress = time.monotonic()

    def handle(self, message: Message) -> None:
        """Return only when the message may be committed."""
        for attempt in range(1, self.attempts + 1):
            try:
                alert = parse_alert(self.registry.decode(message.value()))
                question = (
                    f"Review the credit application of applicant sk_id_curr {alert['sk_id_curr']}. "
                    f"Risk alert {alert['rule']}: observed {alert['observed_value']:g}, "
                    f"threshold {alert['threshold']:g}."
                )
                self.service.review(
                    "alert", alert["alert_id"], alert["sk_id_curr"], question, "risk-alerts", alert
                )
                return
            except (BadRecord, DecodeError) as error:
                return self.dead_letter(message, "invalid_record", str(error))
            except ApplicantNotFound as error:
                return self.dead_letter(message, "unknown_applicant", str(error))
            except (ToolsUnavailable, OSError) as error:  # OSError: the schema registry
                if attempt == self.attempts:
                    return self.dead_letter(message, "dependency_unavailable", str(error))
                log.warning("attempt %d failed: %s", attempt, error)
                if self.stopping.wait(self.backoff * 2 ** (attempt - 1)):
                    raise
            except (psycopg.Error, PoolTimeout):
                raise
            except Exception as error:
                log.exception("review failed")
                return self.dead_letter(message, "processing_error", type(error).__name__)

    def dead_letter(self, message: Message, reason: str, detail: str) -> None:
        record = {
            "source_topic": message.topic(),
            "source_partition": message.partition(),
            "source_offset": message.offset(),
            "reason": f"{reason}: {detail}",
            "payload": message.value(),
        }
        errors: list = []
        self.producer.produce(
            self.dead_letter_topic,
            key=message.key(),
            value=self.registry.encode(self.dead_letter_topic, "dead_letter", record),
            on_delivery=lambda error, _: error and errors.append(error),
        )
        if self.producer.flush(30) or errors:
            raise KafkaException(f"dead-letter record was not delivered: {errors}")
        DEAD_LETTERS.labels(reason).inc()
        log.warning("dead-lettered offset %s: %s (%s)", message.offset(), reason, detail)

    def run(self, topic: str) -> None:
        self.consumer.subscribe([topic])
        try:
            while not self.stopping.is_set():
                self.last_progress = time.monotonic()
                message = self.consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    log.warning("consume error: %s", message.error())
                    continue
                self.handle(message)
                self.consumer.commit(message=message, asynchronous=False)
        finally:
            self.consumer.close()


def serve_probes(worker: Worker, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path == "/metrics":
                status, body = 200, generate_latest()
            else:
                stalled = time.monotonic() - worker.last_progress > STALL_SECONDS
                status, body = (503, b"stalled") if stalled else (200, b"ok")
            self.send_response(status)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def consumer_config(bootstrap: str, group: str) -> dict:
    return {
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        # Longer than the slowest review, so a slow model does not trigger a rebalance.
        "max.poll.interval.ms": 900_000,
    }


def main() -> None:
    service = build_service()
    bootstrap = require("KAFKA_BOOTSTRAP_SERVERS")
    worker = Worker(
        service,
        Consumer(consumer_config(bootstrap, os.environ.get("KAFKA_GROUP_ID", "credit-review-worker"))),
        Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True}),
        Registry(require("SCHEMA_REGISTRY_URL")),
        os.environ.get("KAFKA_DLQ_TOPIC", "credit.dlq"),
    )
    signal.signal(signal.SIGTERM, lambda *_: worker.stopping.set())
    serve_probes(worker, int(os.environ.get("PORT", "8080")))
    worker.run(os.environ.get("KAFKA_ALERT_TOPIC", "credit.risk-alerts"))


if __name__ == "__main__":
    main()
