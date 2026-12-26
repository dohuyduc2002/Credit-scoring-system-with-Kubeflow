"""Runs analyses in a bounded pool and resumes those a restart left behind."""

import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.types import Command
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from ai_platform.analytics import tracing
from ai_platform.analytics.dashboard import publisher_from_env
from ai_platform.analytics.graph import build, pending_gate, view
from ai_platform.analytics.llm import chat_model
from ai_platform.analytics.semantic import SemanticLayer
from ai_platform.analytics.settings import app_db_conninfo, require
from ai_platform.analytics.store import Store
from ai_platform.analytics.telemetry import RUNS

log = logging.getLogger("analytics")


def checkpointer(conninfo: str) -> tuple[PostgresSaver, ConnectionPool]:
    """LangGraph's tables in schema `analytics`, created or migrated by one replica at a time."""
    pool = ConnectionPool(
        conninfo,
        min_size=1,
        max_size=8,
        open=True,
        kwargs={"autocommit": True, "row_factory": dict_row, "prepare_threshold": 0},
        configure=lambda conn: conn.execute("set search_path = analytics"),
    )
    saver = PostgresSaver(pool)
    with psycopg.connect(conninfo, autocommit=True) as lock:
        # Polled: a blocked statement would hold back the concurrent index builds of the other replica.
        query = "select pg_try_advisory_lock(hashtextextended('analytics.setup', 0))"
        while not lock.execute(query).fetchone()[0]:
            time.sleep(0.5)
        saver.setup()
    return saver, pool


class Service:
    def __init__(
        self,
        store: Store,
        workflow,
        graph,
        workers: int = 2,
        sweep_seconds: float = 5,
        retry_seconds: float = 30,
    ) -> None:
        self.store, self.workflow, self.graph = store, workflow, graph
        self.retry_seconds = retry_seconds
        self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="analysis")
        self.inflight: set[str] = set()
        self.lock = threading.Lock()
        self.closed = threading.Event()
        self.sweep_seconds = sweep_seconds
        self.sweeper = threading.Thread(target=self._sweep, daemon=True)

    def start(self) -> None:
        self.sweeper.start()

    def close(self) -> None:
        self.closed.set()
        self.pool.shutdown(wait=True, cancel_futures=True)

    def submit(self, id_: str) -> None:
        with self.lock:
            if id_ in self.inflight or self.closed.is_set():
                return
            self.inflight.add(id_)
        self.pool.submit(self._run, id_)

    def _sweep(self) -> None:
        while True:
            try:
                for id_ in self.store.running(self.retry_seconds):
                    self.submit(id_)
            except Exception:
                log.warning("could not list running analyses", exc_info=True)
            if self.closed.wait(self.sweep_seconds):
                return

    def _run(self, id_: str) -> None:
        again = False
        try:
            with self.store.lease(id_) as held:
                if held:
                    self.advance(id_)
                    again = True
        except Exception:
            log.exception("analysis %s failed", id_)
            self._failed(id_)
        finally:
            with self.lock:
                self.inflight.discard(id_)
        # A decision may have arrived while the lease was still held.
        if again and not self.closed.is_set():
            try:
                if self.store.get(id_)["status"] == "running":
                    self.submit(id_)
            except Exception:
                log.warning("could not check analysis %s", id_, exc_info=True)

    def _failed(self, id_: str) -> None:
        try:
            failures = self.store.get(id_)["failures"] + 1
            fields = {"failures": failures}
            if failures >= self.workflow.policy.run_failures:
                fields |= {
                    "status": "stopped",
                    "stop_reason": f"the run failed {failures} times; see the logs",
                }
                RUNS.labels("stopped").inc()
            self.store.update(id_, **fields)
        except Exception:
            log.warning("could not record the failure of %s", id_, exc_info=True)

    def advance(self, id_: str) -> None:
        """Run from the last checkpoint to the next gate or the end. The caller holds the lease."""
        row = self.store.get(id_)
        if row["status"] != "running":
            return
        config = self.workflow.config(id_)
        snapshot = self.graph.get_state(config)
        gate = pending_gate(snapshot)
        decision = row["pending_decision"]
        if gate:
            if not decision or decision["ref"] != gate["ref"]:
                return self._settle(id_, config)
            start = Command(resume=decision)
        elif snapshot.values:
            start = None
        else:
            start = {"analysis_id": id_, "question": row["question"], "decisions": []}
        if start is not None or snapshot.next:
            with tracing.analysis(id_):
                stream = self.graph.stream(start, config, stream_mode=["tasks", "values"], durability="sync")
                for mode, event in stream:
                    if mode == "tasks" and "input" in event:
                        self.store.update(id_, stage=event["name"])
                    elif mode == "values":
                        self.store.update(id_, view=view(event))
        self._settle(id_, config)

    def _settle(self, id_: str, config: dict) -> None:
        snapshot = self.graph.get_state(config)
        gate = pending_gate(snapshot)
        state = snapshot.values
        fields = {"view": view(state), "pending_decision": None, "gate": gate}
        if gate:
            fields |= {"status": "waiting", "stage": gate["gate"]}
        else:
            status = state.get("status")
            if snapshot.next or status not in ("published", "stopped", "rejected"):
                raise RuntimeError(f"the run ended without an outcome: {status}")
            fields |= {"status": status, "stop_reason": state.get("stop_reason")}
            RUNS.labels(status).inc()
        self.store.update(id_, **fields)


def build_service() -> Service:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    tracing.start()
    conninfo = app_db_conninfo()
    saver, _ = checkpointer(conninfo)
    semantic = SemanticLayer(require("SEMANTIC_MCP_URL"), require("GATEWAY_API_KEY"))
    workflow, graph = build(chat_model(), semantic, publisher_from_env(), saver)
    return Service(Store(conninfo), workflow, graph, int(os.environ.get("ANALYTICS_WORKERS", "2")))
