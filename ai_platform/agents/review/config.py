"""Build the review service from the environment; the API and the worker share it."""

import hashlib
import logging
import os
from pathlib import Path

from ai_platform.agents.review.a2a import A2AClient
from ai_platform.agents.review.evidence import EvidenceSource
from ai_platform.agents.review.service import ReviewService
from ai_platform.agents.review.store import ReviewStore
from ai_platform.agents.settings import app_db_conninfo, require


def prompt_revision(directory: Path) -> str:
    """Digest of the prompt files the AgentTemplates include, mounted from the same ConfigMap."""
    files = sorted(p for p in directory.iterdir() if p.is_file() and not p.name.startswith("."))
    if not files:
        raise FileNotFoundError(f"no prompts in {directory}")
    digest = hashlib.sha256()
    for path in files:
        digest.update(f"{path.name}\0{path.read_text()}\0".encode())
    return digest.hexdigest()[:16]


def build_service() -> ReviewService:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return ReviewService(
        store=ReviewStore(app_db_conninfo(read_only=False)),
        evidence=EvidenceSource(require("EVIDENCE_MCP_URL"), require("GATEWAY_API_KEY")),
        agent=A2AClient(
            require("AGENT_A2A_URL"),
            user="credit-review",
            timeout=float(os.environ.get("AGENT_TIMEOUT_SECONDS", "240")),
        ),
        prompt_revision=prompt_revision(Path(require("PROMPTS_DIR"))),
        model_revision=require("LLM_MODEL_REVISION"),
    )
