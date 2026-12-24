create schema if not exists rag;
create extension if not exists vector;

create table if not exists rag.document_chunks (
    chunk_id        text primary key,
    document_id     text not null,
    title           text not null,
    section         text not null,
    content         text not null,
    content_sha256  text not null,
    corpus_revision text not null,
    embedding       vector(384) not null,
    created_at      timestamptz not null default now()
);

create index if not exists document_chunks_fts on rag.document_chunks
    using gin (to_tsvector('english', section || ' ' || content));

-- One row: the revision readers see and the embedding model that produced its vectors.
create table if not exists rag.corpus_state (
    singleton       boolean primary key default true check (singleton),
    corpus_revision text not null,
    embedding_model text not null,
    activated_at    timestamptz not null default now()
);
