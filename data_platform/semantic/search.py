"""Search the text modelled in the `context` database (dbt, dbt_context_engineering).

The query is the package's vector_search and embed macros, compiled once by dbt from
analyses/search_context.sql. The caller's words reach ClickHouse only as query parameters.
"""

from __future__ import annotations

import os
import threading
from pathlib import Path

from ai_platform.agents.server import ToolFailure
from clickhouse_connect.driver.exceptions import DatabaseError

from data_platform import db
from data_platform.ingestion.metrics import run_dbt_tool

SOURCE_TYPES = ("policy", "metric", "model")
DEFAULT_MODEL = "local-hashing-v2"
# Cosine similarity below which a passage is not returned. In the evaluation of test_context.py no
# unrelated question scores above 0.15; an external model has its own scale, so set
# SEARCH_CONTEXT_MIN_SCORE for it.
MIN_SCORE = {DEFAULT_MODEL: 0.16}
EXTERNAL_MIN_SCORE = 0.5
MAX_LIMIT = 8


class ContextSearch:
    def __init__(self, project: Path, timeout: float | None = None) -> None:
        """Compile the query in `project`, a private copy of the dbt project (project_copy)."""
        self.model = os.environ.get("EMBEDDING_MODEL") or DEFAULT_MODEL
        self.min_score = float(
            os.environ.get("SEARCH_CONTEXT_MIN_SCORE")
            or MIN_SCORE.get(self.model, EXTERNAL_MIN_SCORE)
        )
        self.timeout = timeout or float(os.environ.get("SEMANTIC_QUERY_TIMEOUT_SECONDS", "30"))
        target = project / "target"
        # dbt creates its default schema if it cannot see it; the read-only account sees `system`.
        run_dbt_tool(
            "dbt", "compile", "--quiet", "--select", "search_context", project=project,
            DBT_TARGET_PATH=str(target), DBT_LOG_PATH=str(project / "logs"), DBT_SCHEMA="system",
        )  # fmt: skip
        compiled = target / "compiled/credit_platform/analyses/search_context.sql"
        self.sql = compiled.read_text().strip()
        self._client = None
        self._lock = threading.Lock()

    @property
    def client(self):
        with self._lock:
            if self._client is None:
                self._client = db.clickhouse()
            return self._client

    def search(self, question: str, source_types: list[str] | None, limit: int) -> dict:
        question = question.strip()
        if not 3 <= len(question) <= 500:
            raise ToolFailure("invalid_argument", "question takes 3 to 500 characters")
        wanted = list(SOURCE_TYPES) if source_types is None else source_types
        if not wanted or set(wanted) - set(SOURCE_TYPES):
            raise ToolFailure("invalid_argument", f"source_types takes {', '.join(SOURCE_TYPES)}")
        if not 1 <= limit <= MAX_LIMIT:
            raise ToolFailure("invalid_argument", f"limit must be between 1 and {MAX_LIMIT}")
        try:
            rows = self.client.query(
                self.sql,
                parameters={"question": question, "source_types": wanted, "limit": limit},
                settings={"max_execution_time": self.timeout},
            ).result_rows
        except DatabaseError as error:
            if "UNKNOWN_TABLE" in str(error) or "UNKNOWN_DATABASE" in str(error):
                raise ToolFailure("unavailable", "the context has not been built yet") from None
            raise
        passages = [
            {
                "id": source_id,
                "source_type": source_type,
                "title": title,
                "text": text,
                "citation_url": url or None,
                "score": round(score, 4),
            }
            for source_id, source_type, title, text, url, score in rows
            if score >= self.min_score
        ]
        return {"embedding_model": self.model, "passages": passages}
