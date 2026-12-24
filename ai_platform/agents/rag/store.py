"""pgvector storage: atomic ingestion and hybrid (vector plus full text) search."""

import hashlib
from dataclasses import dataclass
from pathlib import Path

import psycopg
from pydantic import BaseModel

from ai_platform.agents.rag.chunking import Chunk
from ai_platform.agents.rag.embeddings import Embedder

SCHEMA_SQL = Path(__file__).with_name("schema.sql")
CANDIDATES = 20
RRF_K = 60
COLUMNS = "chunk_id, document_id, title, section, content, content_sha256, corpus_revision"


class CorpusUnavailable(RuntimeError):
    pass


class PolicyChunk(BaseModel):
    chunk_id: str
    document_id: str
    title: str
    section: str
    content: str
    content_sha256: str
    corpus_revision: str
    score: float | None = None


@dataclass(frozen=True)
class IngestReport:
    corpus_revision: str
    added: int
    updated: int
    removed: int
    unchanged: int


def _literal(vector: list[float]) -> str:
    return "[" + ",".join(repr(value) for value in vector) + "]"


def corpus_revision(chunks: list[Chunk], model_id: str) -> str:
    lines = sorted(f"{chunk.chunk_id}:{chunk.content_sha256}" for chunk in chunks)
    return hashlib.sha256("\n".join([model_id, *lines]).encode()).hexdigest()[:16]


def ingest(
    conn: psycopg.Connection, embedder: Embedder, chunks: list[Chunk], *, reembed: bool = False
) -> IngestReport:
    """Make the stored corpus equal to `chunks` in one transaction, so readers never see a mix."""
    revision = corpus_revision(chunks, embedder.model_id)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("select pg_advisory_xact_lock(hashtext('rag.ingest'))")
        cur.execute(SCHEMA_SQL.read_text())
        cur.execute("select embedding_model from rag.corpus_state")
        state = cur.fetchone()
        stored_model = state[0] if state else None
        if stored_model not in (None, embedder.model_id) and not reembed:
            raise CorpusUnavailable(
                f"the corpus was embedded with {stored_model!r}, not {embedder.model_id!r}; use --reembed"
            )
        cur.execute("select chunk_id, content_sha256 from rag.document_chunks")
        stored = dict(cur.fetchall())
        rewrite_all = stored_model != embedder.model_id
        changed = [c for c in chunks if rewrite_all or stored.get(c.chunk_id) != c.content_sha256]
        vectors = embedder.embed([f"{c.title}. {c.section}. {c.content}" for c in changed]) if changed else []
        for chunk, vector in zip(changed, vectors, strict=True):
            cur.execute(
                """
                insert into rag.document_chunks
                    (chunk_id, document_id, title, section, content, content_sha256,
                     corpus_revision, embedding)
                values (%s, %s, %s, %s, %s, %s, %s, %s::vector)
                on conflict (chunk_id) do update set
                    document_id = excluded.document_id, title = excluded.title, section = excluded.section,
                    content = excluded.content, content_sha256 = excluded.content_sha256,
                    embedding = excluded.embedding, created_at = now()
                """,
                (
                    chunk.chunk_id,
                    chunk.document_id,
                    chunk.title,
                    chunk.section,
                    chunk.content,
                    chunk.content_sha256,
                    revision,
                    _literal(vector),
                ),
            )
        ids = [chunk.chunk_id for chunk in chunks]
        cur.execute("delete from rag.document_chunks where not chunk_id = any(%s)", (ids,))
        removed = cur.rowcount
        cur.execute(
            "update rag.document_chunks set corpus_revision = %s where corpus_revision <> %s",
            (revision, revision),
        )
        cur.execute(
            """
            insert into rag.corpus_state (corpus_revision, embedding_model) values (%s, %s)
            on conflict (singleton) do update set corpus_revision = excluded.corpus_revision,
                embedding_model = excluded.embedding_model, activated_at = now()
            where rag.corpus_state.corpus_revision <> excluded.corpus_revision
            """,
            (revision, embedder.model_id),
        )
    added = sum(1 for chunk in changed if chunk.chunk_id not in stored)
    return IngestReport(revision, added, len(changed) - added, removed, len(chunks) - len(changed))


def check_corpus(conn: psycopg.Connection, embedder: Embedder) -> str:
    """Return the active revision, refusing an empty corpus or vectors from another model."""
    with conn.cursor(row_factory=psycopg.rows.tuple_row) as cur:
        cur.execute("select corpus_revision, embedding_model from rag.corpus_state")
        state = cur.fetchone()
    if state is None:
        raise CorpusUnavailable("no policy corpus has been ingested")
    revision, model_id = state
    if model_id != embedder.model_id:
        raise CorpusUnavailable(
            f"the corpus was embedded with {model_id!r} but queries would use {embedder.model_id!r}"
        )
    return revision


SEARCH_SQL = f"""
with query as (
    select %(vector)s::vector as vector,
           nullif(replace(plainto_tsquery('english', %(text)s)::text, '&', '|'), '')::tsquery as words
), semantic as (
    select chunk_id, 1 - (embedding <=> query.vector) as similarity,
           row_number() over (order by embedding <=> query.vector, chunk_id) as rank
    from rag.document_chunks, query
), lexical as (
    select chunk_id,
           row_number() over (order by ts_rank_cd(to_tsvector('english', section || ' ' || content),
                                                  query.words) desc, chunk_id) as rank
    from rag.document_chunks, query
    where to_tsvector('english', section || ' ' || content) @@ query.words
)
select {COLUMNS},
       coalesce(1.0 / ({RRF_K} + semantic.rank), 0) * (semantic.rank <= {CANDIDATES})::int
       + coalesce(1.0 / ({RRF_K} + lexical.rank), 0) as score
from rag.document_chunks
join semantic using (chunk_id)
left join lexical using (chunk_id)
where semantic.similarity >= %(min_similarity)s or lexical.rank <= {CANDIDATES}
order by score desc, chunk_id
limit %(top_k)s
"""


def search(
    conn: psycopg.Connection, embedder: Embedder, query: str, top_k: int, min_similarity: float
) -> tuple[str, list[PolicyChunk]]:
    """Reciprocal rank fusion of cosine and full-text rankings. No match means an empty list."""
    vector = embedder.embed([query])[0]
    with conn.transaction():
        conn.execute("set transaction isolation level repeatable read")
        revision = check_corpus(conn, embedder)
        params = {"vector": _literal(vector), "text": query, "top_k": top_k, "min_similarity": min_similarity}
        with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
            rows = cur.execute(SEARCH_SQL, params).fetchall()
    return revision, [PolicyChunk(**{**row, "score": float(row["score"])}) for row in rows]


def get_chunk(conn: psycopg.Connection, chunk_id: str) -> PolicyChunk | None:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        row = cur.execute(
            f"select {COLUMNS} from rag.document_chunks where chunk_id = %s", (chunk_id,)
        ).fetchone()
    return PolicyChunk(**row) if row else None
