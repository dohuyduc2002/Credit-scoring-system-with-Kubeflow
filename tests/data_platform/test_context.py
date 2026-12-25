"""The agents' search context: dbt_context_engineering on ClickHouse, the models in `context` and
search_context of semantic-mcp."""

import asyncio
import json
import os
import shutil
import subprocess
import sys
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from xml.etree import ElementTree

import httpx2
import pytest
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from ai_platform.agents.rag.chunking import CORPUS_DIR
from ai_platform.agents.rag.embeddings import HashingEmbedder
from ai_platform.agents.server import ToolFailure
from data_platform import db
from data_platform.ingestion.metrics import DBT_DIR, project_copy, run_dbt_tool
from data_platform.ingestion.policies import load_policies, sections
from data_platform.semantic.catalog import read_metrics
from data_platform.semantic.search import ContextSearch
from tests.data_platform.test_semantic import (  # noqa: F401
    TOKEN,
    call,
    layer,  # noqa: F401
    url,
)

ROOT = Path(__file__).resolve().parents[2]
READER_XML = ROOT / "infra/kubernetes/data-platform/clickhouse/reader.xml"
TABLES = ("documents", "sentences", "chunks", "chunk_embeddings", "knowledge_base")
BUILD = ("build", "--select", "documents+")


def rows(sql: str) -> list[tuple]:
    return db.clickhouse().query(sql).result_rows


def contents() -> dict[str, list[tuple]]:
    """Every row of the context tables, without the order ClickHouse happens to return."""
    return {t: sorted(rows(f"SELECT * FROM context.{t}"), key=repr) for t in TABLES}


def embedding_blocks() -> dict[str, int]:
    """The insert block of each embedding row: it changes only when the row is written again."""
    return dict(rows("SELECT chunk_id, toUInt64(splitByChar('_', _part)[2]) "
                     "FROM context.chunk_embeddings"))  # fmt: skip


@pytest.fixture(scope="module")
def search(warehouse) -> Iterator[ContextSearch]:
    with project_copy() as (project, _):
        yield ContextSearch(project)


def ids(search: ContextSearch, question: str, source_types=None, limit=3) -> list[str]:
    return [p["id"] for p in search.search(question, source_types, limit)["passages"]]


def test_documents_cover_the_policies_metrics_and_gold_models(search):
    with project_copy() as (project, _):
        offered = set(read_metrics(project / "target/manifest.json"))
    by_type: dict[str, set[str]] = {}
    for document_id, source_type in rows("SELECT document_id, source_type FROM context.documents"):
        by_type.setdefault(source_type, set()).add(document_id.split(":", 1)[1])
    assert by_type["policy"] == {row[0] for row in sections()}
    assert by_type["metric"] == offered
    assert by_type["model"] == {path.stem for path in (DBT_DIR / "models/gold").glob("*.sql")}
    [[chunks, searchable]] = rows(
        "SELECT (SELECT count() FROM context.chunks), (SELECT count() FROM context.knowledge_base)"
    )
    assert chunks == searchable >= len(set().union(*by_type.values()))


def test_nothing_but_the_project_and_the_policies_reaches_the_context(warehouse):
    """No applicant data: every parent of a context model is another one, or the policies."""
    with project_copy() as (project, _):
        manifest = json.loads((project / "target/manifest.json").read_text())
    context = {
        unique_id: node
        for unique_id, node in manifest["nodes"].items()
        if node["resource_type"] == "model" and node["schema"] == "context"
    }
    assert sorted(node["name"] for node in context.values()) == sorted(TABLES)
    parents = {parent for unique_id in context for parent in manifest["parent_map"][unique_id]}
    assert parents - set(context) == {"source.credit_platform.bronze.policy_sections"}
    assert not any(n["package_name"] == "dbt_context_engineering" and n["resource_type"] != "macro"
                   for n in manifest["nodes"].values())  # fmt: skip


def test_sentences_break_only_at_punctuation_before_white_space(warehouse):
    texts = rows(
        "SELECT sentence_text FROM context.sentences "
        "WHERE document_id = 'policy:affordability#income-ratios' ORDER BY sentence_index"
    )
    joined = [text for [text] in texts]
    assert any("0.35" in text and "written affordability note" in text for text in joined)
    assert all(text.endswith((".", "!", "?")) for text in joined)


@pytest.fixture(scope="module")
def embedding_sql(warehouse) -> str:
    """The SQL of the default embedding, for one query parameter."""
    with project_copy() as (project, target):
        compiled = subprocess.run(
            [str(Path(sys.executable).parent / "dbt"), "compile", "--quiet", "--output", "json",
             "--inline", "select {{ local_hashing_embedding('{text:String}') }}"],
            cwd=project, env=os.environ | target | {"DBT_PROFILES_DIR": str(project)},
            capture_output=True, text=True, check=True,
        )  # fmt: skip
    return json.loads(compiled.stdout)["compiled"]


def test_the_default_embedding_is_deterministic_and_tolerates_word_forms(embedding_sql):
    def embed(text: str) -> list[float]:
        return db.clickhouse().query(embedding_sql, {"text": text}).result_rows[0][0]

    def similarity(a: str, b: str) -> float:
        return sum(x * y for x, y in zip(embed(a), embed(b), strict=True))

    for text in ("annuity to income ratio", "", "the of and", "tax", "x" * 500):
        vector = embed(text)
        assert vector == embed(text), text
        assert len(vector) == 2048
        assert sum(x * x for x in vector) == pytest.approx(1, abs=1e-5), text
    assert embed("The ratios, of INCOME!") == embed("ratio income")
    unrelated = similarity("affordable instalment", "population stability index")
    for one, other in (("affordable", "affordability"), ("instalment", "installment"),
                       ("utilisation", "utilization"), ("behaviour", "behavior"),
                       ("verified", "verification")):  # fmt: skip
        assert similarity(one, other) > max(0.2, unrelated + 0.15), (one, other)
    # What the build stored is this function of the chunk's text.
    for text, stored in rows("SELECT concat(title, ' ', section, ' ', chunk_text), embedding "
                             "FROM context.chunk_embeddings ORDER BY chunk_id LIMIT 3"):  # fmt: skip
        assert stored == embed(text)


AFFORD, BUREAU, REVIEW = "policy:affordability#", "policy:bureau-history#", "policy:manual-review#"
GOVERN, DECLINE = "policy:model-governance#", "policy:adverse-action#"
# Each question with the documents that answer it. The first 27 chose the dimension and the weights
# of the default embedding; the last 12 were not used for that.
QUESTIONS = (
    ("what counts as an affordable instalment", AFFORD + "purpose", AFFORD + "income-ratios"),
    ("when can a borrower afford the loan", AFFORD + "purpose", AFFORD + "income-ratios"),
    ("how do we check affordability", AFFORD + "purpose", AFFORD + "income-ratios"),
    ("what annuity to income ratio needs a written note", AFFORD + "income-ratios"),
    ("how is declared income verified", AFFORD + "income-verification"),
    ("what if the loan is bigger than the price of the goods",
     AFFORD + "goods-price-and-loan-amount"),
    ("how is default rate defined", "metric:default_rate"),
    ("share of borrowers who defaulted", "metric:default_rate", "model:fct_applications"),
    ("what does late payment mean", "metric:late_payment_rate", "model:fct_installments"),
    ("how are late installments measured", "metric:late_payment_rate", "model:fct_installments",
     "metric:installment_count"),
    ("how is the credit to income ratio metric computed", "metric:avg_credit_income_ratio"),
    ("average loan size per application", "metric:avg_credit_amount"),
    ("running total of lending over time", "metric:cumulative_credit_amount"),
    ("what happens when an applicant has no bureau record", BUREAU + "thin-files"),
    ("how are outstanding arrears handled", BUREAU + "overdue-amounts"),
    ("which information comes from other lenders", BUREAU + "sources-used",
     "model:fct_bureau_credits"),
    ("can gender be used as a reason for a decision", DECLINE + "protected-attributes",
     "model:dim_applicant"),
    ("how can an applicant appeal a declined decision", DECLINE + "right-to-contest"),
    ("what must a rejection letter contain", DECLINE + "notice-of-decline"),
    ("which cases go to a human reviewer", REVIEW + "when-a-case-is-referred"),
    ("is every override logged", REVIEW + "override-logging"),
    ("may an automated assistant approve an application", REVIEW + "automated-assistants"),
    ("when is a feature considered drifted", GOVERN + "drift-monitoring"),
    ("what is required before a challenger replaces the champion",
     GOVERN + "promotion-of-a-new-model"),
    ("can trends over time be trusted given how application dates are made",
     "model:fct_applications"),
    ("do features use history from after the application", "model:feat_applicant_credit",
     BUREAU + "sources-used", "model:fct_bureau_credits"),
    ("how is card utilization used in assessing past repayment behavior",
     BUREAU + "internal-repayment-behaviour"),
    ("is this repayment affordable for the borrower", AFFORD + "purpose",
     AFFORD + "income-ratios"),
    ("verifying a customer's earnings", AFFORD + "income-verification"),
    ("how many instalments were paid", "metric:installment_count", "model:fct_installments"),
    ("definition of the total amount of credit", "metric:total_credit_amount"),
    ("applications whose outcome is known", "metric:labelled_application_count",
     "model:fct_applications"),
    ("who can overrule the model", REVIEW + "reviewer-duties", REVIEW + "override-logging"),
    ("how is population stability monitored", GOVERN + "drift-monitoring"),
    ("which version of the model made a prediction", GOVERN + "model-inventory-and-versions"),
    ("may religion influence the decision", DECLINE + "protected-attributes"),
    ("table listing loan types", "model:dim_contract_type"),
    ("do bots reject applications", REVIEW + "automated-assistants"),
    ("summarise behaviour on earlier loans", BUREAU + "internal-repayment-behaviour",
     "model:fct_installments"),
)  # fmt: skip
UNRELATED = (
    "how do I bake sourdough bread", "what is the capital of France",
    "who won the football world cup", "what is the weather in Paris today",
    "recommend a good science fiction novel", "how to fix a flat bicycle tyre", "zzz qqq",
)  # fmt: skip


def test_retrieval_evaluation(search):
    first, top_three, missed = 0, 0, []
    for question, *expected in QUESTIONS:
        result = search.search(question, None, 3)
        assert result["embedding_model"] == "local-hashing-v2"
        passages = result["passages"]
        scores = [p["score"] for p in passages]
        assert scores == sorted(scores, reverse=True), question
        assert all(score >= search.min_score for score in scores), question
        found = [p["id"].rsplit("::", 1)[0] for p in passages]
        first += bool(found) and found[0] in expected
        if set(found) & set(expected):
            top_three += 1
        else:
            missed.append(question)
    # What local-hashing-v2 reaches on these; it knows no synonyms.
    assert first >= 27 and top_three >= 32, f"{first} {top_three} {missed}"
    assert "what counts as an affordable instalment" not in missed
    for question in UNRELATED:
        assert search.search(question, None, 8)["passages"] == [], question


def test_passages_cite_their_policy_section(search):
    for passage in search.search("annuity to income ratio written note", None, 8)["passages"]:
        if passage["source_type"] != "policy":
            assert passage["citation_url"] is None
            continue
        path, anchor = passage["citation_url"].split("#")
        assert (ROOT / path).is_file() and f"#{anchor}::" in passage["id"]


def test_source_types_and_limit(search):
    question = "what annuity to income ratio needs a written note"
    assert all(i.startswith("metric:") for i in ids(search, question, ["metric"], 8))
    assert len(ids(search, question, limit=1)) == 1


@pytest.mark.parametrize(
    ("question", "source_types", "limit"),
    [("ab", None, 5), ("  a  ", None, 5), ("x" * 501, None, 5), ("default rate", [], 5),
     ("default rate", ["applicant"], 5), ("default rate", None, 0), ("default rate", None, 9)],
)  # fmt: skip
def test_refused_searches(search, question, source_types, limit):
    with pytest.raises(ToolFailure) as failure:
        search.search(question, source_types, limit)
    assert failure.value.code == "invalid_argument"


@pytest.mark.parametrize(
    "question",
    [
        "default rate'; DROP TABLE context.knowledge_base; --",
        "default rate' OR '1'='1",
        "default rate\\' UNION ALL SELECT * FROM gold.fct_applications --",
        "default rate {limit:UInt8} {source_types:Array(String)}",
        "default rate {{ 7 * 7 }} {% raise %}",
        "default rate %(x)s $$ \x00 \n /* */",
    ],
)
def test_a_question_stays_a_value(search, question):
    sql, before = search.sql, contents()
    passages = search.search(question, None, 3)["passages"]
    assert passages and passages[0]["id"].startswith("metric:default_rate")
    assert search.sql == sql and question not in sql
    assert contents() == before


def test_the_reader_account_searches_and_cannot_write(search, monkeypatch):
    """The grants of reader.xml, given to a user of the test server."""
    admin = db.clickhouse()
    admin.command("CREATE USER OR REPLACE credit_reader IDENTIFIED BY 'reader' SETTINGS readonly=2")
    admin.command("CREATE DATABASE IF NOT EXISTS stream")
    admin.command("CREATE TABLE IF NOT EXISTS stream.bureau_merged (x UInt8) ENGINE = Memory")
    for query in ElementTree.parse(READER_XML).getroot().iter("query"):
        admin.command(f"{query.text} TO credit_reader")
    monkeypatch.setenv("CLICKHOUSE_USER", "credit_reader")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "reader")
    with project_copy() as (project, _):
        reader = ContextSearch(project)
        assert ids(reader, "how is default rate defined", limit=1) == ["metric:default_rate::1"]
    for statement in (
        "DROP TABLE context.knowledge_base",
        "INSERT INTO context.documents SELECT * FROM context.documents",
        "SELECT * FROM bronze.policy_sections",
    ):
        with pytest.raises(Exception, match="ACCESS_DENIED|READONLY"):
            db.clickhouse().command(statement)


def test_over_mcp(url):  # noqa: F811
    _, [found, nothing, short] = call(
        url,
        ("search_context", {"question": "how is default rate defined", "limit": 2}),
        ("search_context", {"question": "what is the capital of France",
                            "source_types": ["policy"]}),
        ("search_context", {"question": "a"}),
    )  # fmt: skip
    found = found.structured_content
    assert found["embedding_model"] == "local-hashing-v2"
    assert set(found["passages"][0]) == {"id", "source_type", "title", "text", "citation_url",
                                         "score"}  # fmt: skip
    assert found["passages"][0]["id"] == "metric:default_rate::1"
    assert nothing.structured_content["passages"] == []
    assert short.is_error and "invalid_argument" in short.content[0].text

    async def schema() -> dict:
        headers = {"Authorization": f"Bearer {TOKEN}"}
        async with httpx2.AsyncClient(headers=headers, timeout=60, trust_env=False) as http:
            async with Client(streamable_http_client(f"{url}/mcp", http_client=http)) as client:
                tools = {tool.name: tool for tool in (await client.list_tools()).tools}
                return tools["search_context"].input_schema

    inputs = asyncio.run(schema())
    assert inputs["required"] == ["question"]
    assert set(inputs["properties"]) == {"question", "source_types", "limit"}


@pytest.mark.parametrize(
    "call_sql",
    ["generate(prompt='p', input_column='x')", "classify('x', 'p', '{}')",
     "extract('x', 'p', '{}')", "ai_agg('x', 'p')"],
)  # fmt: skip
def test_unimplemented_ai_functions_raise_the_package_error(warehouse, call_sql):
    with pytest.raises(RuntimeError, match="not implemented for the .clickhouse. adapter"):
        run_dbt_tool("dbt", "compile", "--inline",
                     "{{ config(materialized='table') }}"  # embed() and co. refuse a view
                     f"select {{{{ dbt_context_engineering.{call_sql} }}}}")  # fmt: skip


def test_a_second_build_changes_nothing(warehouse):
    before, blocks = contents(), embedding_blocks()
    run_dbt_tool("dbt", *BUILD)
    assert contents() == before
    assert embedding_blocks() == blocks


def test_only_changed_text_is_embedded_and_deleted_documents_leave_the_search(search, tmp_path):
    corpus = tmp_path / "corpus"
    shutil.copytree(CORPUS_DIR, corpus)
    policy = corpus / "affordability.md"
    policy.write_text(policy.read_text().replace("above 0.35", "above 0.40"))
    (corpus / "manual_review.md").unlink()
    before = embedding_blocks()
    try:
        load_policies(corpus)
        run_dbt_tool("dbt", *BUILD)
        after = embedding_blocks()
        gone = set(before) - set(after)
        assert gone and all(i.startswith("policy:manual-review#") for i in gone)
        changed = {i for i in after if after[i] != before.get(i)}
        assert changed == {"policy:affordability#income-ratios::1"}
        for table in TABLES:
            key = {"knowledge_base": "source_id", "chunks": "chunk_id",
                   "chunk_embeddings": "chunk_id"}.get(table, "document_id")  # fmt: skip
            assert rows(f"SELECT count() FROM context.{table} WHERE {key} LIKE "
                        "'policy:manual-review%'") == [(0,)]  # fmt: skip
        [passage] = search.search("annuity to income ratio written note", None, 1)["passages"]
        assert "above 0.40" in passage["text"]
        assert not any("manual-review" in i
                       for i in ids(search, "every override is logged", limit=8))  # fmt: skip
    finally:
        load_policies()
        run_dbt_tool("dbt", *BUILD)


class Embeddings(BaseHTTPRequestHandler):
    """The OpenAI embeddings wire format, answered with the hashing embedder in 384 numbers."""

    requests: list[tuple[str | None, dict]] = []

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        self.requests.append((self.headers["authorization"], body))
        data = [
            {"object": "embedding", "index": i, "embedding": vector}
            for i, vector in enumerate(HashingEmbedder().embed(body["input"]))
        ]
        reply = json.dumps(
            {"object": "list", "data": data, "model": body["model"],
             "usage": {"prompt_tokens": 1, "total_tokens": 1}}
        ).encode()  # fmt: skip
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(reply)))
        self.end_headers()
        self.wfile.write(reply)

    def log_message(self, *args) -> None:
        pass


def test_another_model_goes_through_ai_embed(warehouse, monkeypatch):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Embeddings)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    endpoint = f"http://127.0.0.1:{server.server_port}/v1/embeddings"
    db.clickhouse().command(
        "CREATE NAMED COLLECTION embedding_api AS provider = 'openai', "
        f"endpoint = '{endpoint}', api_key = 'stand-in-key'"
    )
    monkeypatch.setenv("EMBEDDING_MODEL", "stand-in-embedding")
    monkeypatch.setenv("SEARCH_CONTEXT_MIN_SCORE", "0.15")
    before = embedding_blocks()
    try:
        # A model that may bill needs the package's own opt-in.
        with pytest.raises(RuntimeError, match="AI functions are disabled"):
            run_dbt_tool("dbt", *BUILD)
        assert not Embeddings.requests
        monkeypatch.setenv("AI_FUNCTIONS_ENABLED", "true")
        run_dbt_tool("dbt", *BUILD)
        after = embedding_blocks()
        assert all(after[i] != before[i] for i in before)
        assert rows("SELECT DISTINCT embedding_model FROM context.knowledge_base") == [
            ("stand-in-embedding",)
        ]
        sent = [text for _, body in Embeddings.requests for text in body["input"]]
        assert len(sent) == len(after)
        assert {key for key, _ in Embeddings.requests} == {"Bearer stand-in-key"}
        assert {body["model"] for _, body in Embeddings.requests} == {"stand-in-embedding"}

        run_dbt_tool("dbt", *BUILD)  # nothing changed, so nothing is sent again
        assert sum(len(body["input"]) for _, body in Embeddings.requests) == len(sent)

        admin = db.clickhouse()
        admin.command("CREATE USER OR REPLACE embed_reader SETTINGS readonly=2")
        admin.command("GRANT SELECT ON context.* TO embed_reader")
        with project_copy() as (project, _):
            search = ContextSearch(project)
            with monkeypatch.context() as patch:
                patch.setenv("CLICKHOUSE_USER", "embed_reader")
                patch.setenv("CLICKHOUSE_PASSWORD", "")
                with pytest.raises(Exception, match="ACCESS_DENIED|Not enough privileges"):
                    search.search("how is default rate defined", None, 1)
                admin.command("GRANT AI FUNCTIONS ON *.* TO embed_reader")
                admin.command("GRANT NAMED COLLECTION ON embedding_api TO embed_reader")
                search._client = None
                found = search.search("how is default rate defined", None, 1)
        assert found["embedding_model"] == "stand-in-embedding"
        assert [p["id"] for p in found["passages"]] == ["metric:default_rate::1"]
        assert Embeddings.requests[-1][1]["input"] == ["how is default rate defined"]
    finally:
        db.clickhouse().command("DROP NAMED COLLECTION IF EXISTS embedding_api")
        monkeypatch.undo()
        run_dbt_tool("dbt", *BUILD)
        server.shutdown()
