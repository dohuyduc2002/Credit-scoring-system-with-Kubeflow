"""`python -m ai_platform.agents.rag ingest|search`."""

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

import psycopg

from ai_platform.agents.rag.chunking import CORPUS_DIR, load_corpus
from ai_platform.agents.rag.embeddings import EmbeddingError, embedder_from_env
from ai_platform.agents.rag.store import CorpusUnavailable, ingest, search
from ai_platform.agents.settings import ConfigError, warehouse_conninfo


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m ai_platform.agents.rag")
    commands = parser.add_subparsers(dest="command", required=True)
    ingest_args = commands.add_parser("ingest", help="load the corpus and remove stale chunks")
    ingest_args.add_argument("--corpus", type=Path, default=CORPUS_DIR)
    ingest_args.add_argument("--reembed", action="store_true", help="switch to another embedding model")
    search_args = commands.add_parser("search", help="query the active corpus")
    search_args.add_argument("query")
    search_args.add_argument("--top-k", type=int, default=4)
    args = parser.parse_args(argv)

    try:
        embedder = embedder_from_env()
        read_only = args.command == "search"
        with psycopg.connect(warehouse_conninfo(read_only=read_only), autocommit=True) as conn:
            if args.command == "ingest":
                report = ingest(conn, embedder, load_corpus(args.corpus), reembed=args.reembed)
                print(json.dumps(asdict(report)))
            else:
                revision, hits = search(conn, embedder, args.query, args.top_k, embedder.min_similarity)
                results = [hit.model_dump() for hit in hits]
                print(json.dumps({"corpus_revision": revision, "results": results}, indent=2))
    except (ConfigError, CorpusUnavailable, EmbeddingError, ValueError, psycopg.Error) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
