"""Split the markdown policy corpus into one chunk per section."""

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

CORPUS_DIR = Path(__file__).parent / "corpus"
MAX_CHUNK_CHARS = 1500


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    document_id: str
    title: str
    section: str
    content: str

    @property
    def content_sha256(self) -> str:
        return hashlib.sha256(f"{self.title}\n{self.section}\n{self.content}".encode()).hexdigest()


CHUNK_ID_PATTERN = r"^[a-z0-9-]+#[a-z0-9-]+$"


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def _split_long(body: str) -> list[str]:
    parts: list[str] = []
    for paragraph in re.split(r"\n\s*\n", body):
        if parts and len(parts[-1]) + len(paragraph) + 2 <= MAX_CHUNK_CHARS:
            parts[-1] = f"{parts[-1]}\n\n{paragraph}"
        else:
            parts.append(paragraph)
    return parts


def chunk_document(document_id: str, text: str) -> list[Chunk]:
    """One chunk per `##` section; long sections are split between paragraphs."""
    head, *sections = re.split(r"^## +", text, flags=re.MULTILINE)
    title_match = re.search(r"^# +(.+)$", head, flags=re.MULTILINE)
    if not title_match or not sections:
        raise ValueError(f"{document_id}: expected a '# title' and at least one '## section'")
    chunks: list[Chunk] = []
    for block in sections:
        section, _, body = block.partition("\n")
        for number, part in enumerate(_split_long(body.strip()), start=1):
            suffix = "" if number == 1 else f"-{number}"
            chunk_id = f"{slug(document_id)}#{slug(section)}{suffix}"
            chunks.append(Chunk(chunk_id, slug(document_id), title_match[1].strip(), section.strip(), part))
    if len({chunk.chunk_id for chunk in chunks}) != len(chunks):
        raise ValueError(f"{document_id}: duplicate section headings")
    return chunks


def load_corpus(directory: Path = CORPUS_DIR) -> list[Chunk]:
    files = sorted(directory.glob("*.md"))
    if not files:
        raise ValueError(f"no markdown documents in {directory}")
    return [chunk for path in files for chunk in chunk_document(path.stem, path.read_text(encoding="utf-8"))]
