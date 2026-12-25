"""Load the credit policies into bronze.policy_sections, one row per section."""

from __future__ import annotations

import uuid
from pathlib import Path

from ai_platform.agents.rag.chunking import CORPUS_DIR, chunk_document, slug

from data_platform import db

# Citations name the file and section in this repository.
CITATION_ROOT = "ai_platform/agents/rag/corpus"
COLUMNS = ["document_id", "title", "section", "text", "citation_url"]


def sections(directory: Path = CORPUS_DIR) -> list[list[str]]:
    rows: dict[str, list[str]] = {}
    for path in sorted(directory.glob("*.md")):
        for chunk in chunk_document(path.stem, path.read_text(encoding="utf-8")):
            anchor = slug(chunk.section)
            key = f"{chunk.document_id}#{anchor}"
            if key in rows:  # the retrieval chunker splits long sections; join them again
                rows[key][3] += f"\n\n{chunk.content}"
            else:
                url = f"{CITATION_ROOT}/{path.name}#{anchor}"
                rows[key] = [key, chunk.title, chunk.section, chunk.content, url]
    if not rows:
        raise ValueError(f"no policy documents in {directory}")
    return list(rows.values())


def load_policies(directory: Path = CORPUS_DIR) -> dict[str, int]:
    """Replace the table in one step, so a removed section disappears and readers see no gap."""
    rows = sections(directory)
    client = db.clickhouse()
    db.apply_clickhouse_ddl(client)
    staging = f"bronze._staging_policy_sections_{uuid.uuid4().hex[:12]}"
    client.command(f"CREATE TABLE {staging} AS bronze.policy_sections")
    try:
        client.insert(staging, rows, column_names=COLUMNS)
        client.command(f"EXCHANGE TABLES {staging} AND bronze.policy_sections")
    finally:
        client.command(f"DROP TABLE IF EXISTS {staging} SYNC")
    return {"sections": len(rows)}
