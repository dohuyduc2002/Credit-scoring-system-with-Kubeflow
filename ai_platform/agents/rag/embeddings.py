"""Embedding backends: an OpenAI-compatible endpoint, or a deterministic local hashing embedder."""

import hashlib
import math
import os
import re
from typing import Protocol

import httpx

from ai_platform.agents.settings import ConfigError, require

DIMENSIONS = 384  # rag.document_chunks.embedding is vector(384)
STOPWORDS = frozenset(
    "a an and are as at be by can do does for from has have how if in is it its may must not of on or "
    "should that the their there they this to was what when where which who why will with".split()
)


class EmbeddingError(RuntimeError):
    pass


class Embedder(Protocol):
    model_id: str
    # Cosine similarity below which a passage without a keyword match is not evidence.
    min_similarity: float

    def embed(self, texts: list[str]) -> list[list[float]]: ...


def _normalise(vector: list[float]) -> list[float]:
    norm = math.sqrt(sum(value * value for value in vector))
    if norm == 0:
        # pgvector cosine distance is undefined for a zero vector.
        return [1.0 if index == 0 else 0.0 for index in range(len(vector))]
    return [value / norm for value in vector]


class HashingEmbedder:
    """Signed feature hashing of words and word pairs. Lexical only: for offline use and tests."""

    model_id = "local-hashing-v1"
    min_similarity = 0.3

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [self._embed(text) for text in texts]

    def _embed(self, text: str) -> list[float]:
        words = [
            word[:-1] if len(word) > 3 and word.endswith("s") else word
            for word in re.findall(r"[a-z0-9]+", text.lower())
            if word not in STOPWORDS
        ]
        vector = [0.0] * DIMENSIONS
        for token in words + [f"{a} {b}" for a, b in zip(words, words[1:], strict=False)]:
            digest = hashlib.sha256(token.encode()).digest()
            vector[int.from_bytes(digest[:4], "big") % DIMENSIONS] += 1.0 if digest[4] & 1 else -1.0
        return _normalise(vector)


class OpenAIEmbedder:
    """POST {base_url}/embeddings, the OpenAI wire format."""

    def __init__(self, base_url: str, model: str, api_key: str = "", min_similarity: float = 0.5) -> None:
        self.model_id = model
        self.min_similarity = min_similarity
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self.client = httpx.Client(base_url=base_url.rstrip("/") + "/", headers=headers, timeout=30.0)

    def embed(self, texts: list[str]) -> list[list[float]]:
        try:
            response = self.client.post("embeddings", json={"model": self.model_id, "input": texts})
            response.raise_for_status()
            data = sorted(response.json()["data"], key=lambda item: item["index"])
            vectors = [[float(value) for value in item["embedding"]] for item in data]
        except (httpx.HTTPError, KeyError, TypeError, ValueError) as error:
            raise EmbeddingError("embedding request failed") from error
        if len(vectors) != len(texts) or any(len(vector) != DIMENSIONS for vector in vectors):
            raise EmbeddingError(f"expected {len(texts)} vectors of {DIMENSIONS} dimensions")
        return [_normalise(vector) for vector in vectors]


def embedder_from_env() -> Embedder:
    backend = require("EMBEDDINGS_BACKEND")
    if backend == "hashing":
        return HashingEmbedder()
    if backend == "openai":
        return OpenAIEmbedder(
            require("EMBEDDINGS_URL"),
            require("EMBEDDINGS_MODEL"),
            os.environ.get("EMBEDDINGS_API_KEY", ""),
            float(os.environ.get("EMBEDDINGS_MIN_SIMILARITY", "0.5")),
        )
    raise ConfigError("EMBEDDINGS_BACKEND must be 'hashing' or 'openai'")
