"""The Metabase provisioner against an in-process fake of the endpoints it uses.

The fake rejects unknown fields the way Metabase 0.66's closed request schemas do.
"""

from __future__ import annotations

import json
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count

import pytest
import yaml
from conftest import ROOT

sys.path.insert(0, str(ROOT))

from data_platform.bi.metabase.provision import (
    SPEC_PATH,
    Metabase,
    MetabaseError,
    ensure_database,
    provision,
    warehouse_details,
)

SPEC = yaml.safe_load(SPEC_PATH.read_text())
WAREHOUSE = {"host": "clickhouse", "port": 8123, "dbname": "gold", "user": "bi", "password": "x"}
PASSWORD = "Str0ng-test-password"
FIELDS = {
    "setup": {"token", "user", "prefs"},
    "session": {"username", "password"},
    "database": {"name", "engine", "details"},
    "collection": {"name", "description"},
    "card": {"name", "collection_id", "display", "visualization_settings", "dataset_query"},
    "dashboard": {"name", "description", "collection_id", "dashcards"},
}


class FakeMetabase:
    def __init__(self) -> None:
        self.ids = count(1)
        self.password: str | None = None
        self.objects: dict[str, dict[int, dict]] = {
            kind: {} for kind in ("database", "collection", "card", "dashboard")
        }

    def handle(self, method: str, path: str, body: dict, authorised: bool):
        path, _, _query = path.partition("?")
        if method in ("POST", "PUT"):
            unknown = set(body) - FIELDS[path.split("/")[2]]
            if unknown:
                return 400, {"errors": sorted(unknown)}
        if path == "/api/health":
            return 200, {"status": "ok"}
        if path == "/api/session/properties":
            return 200, {"has-user-setup": self.password is not None, "setup-token": "token-1"}
        if path == "/api/setup":
            if self.password is not None or body["token"] != "token-1":
                return 403, {}
            self.password = body["user"]["password"]
            return 200, {"id": "session-1"}
        if path == "/api/session":
            ok = body["password"] == self.password
            return (200, {"id": "session-1"}) if ok else (401, {})
        if not authorised:
            return 401, {}
        if match := re.fullmatch(r"/api/collection/(\d+)/items", path):
            collection_id = int(match[1])
            data = [
                {"id": i, "name": o["name"], "model": kind}
                for kind in ("card", "dashboard")
                for i, o in self.objects[kind].items()
                if o["collection_id"] == collection_id
            ]
            return 200, {"data": data}
        kind, _, object_id = path.removeprefix("/api/").partition("/")
        store = self.objects[kind]
        if method == "POST":
            new_id = next(self.ids)
            store[new_id] = {"dashcards": [], **body} if kind == "dashboard" else dict(body)
            return 200, {"id": new_id}
        if method == "PUT":
            if kind == "dashboard":
                known = {d["id"] for d in store[int(object_id)]["dashcards"]}
                for dashcard in body["dashcards"]:
                    assert dashcard["id"] < 0 or dashcard["id"] in known
                    if dashcard["id"] < 0:
                        dashcard["id"] = next(self.ids)
            store[int(object_id)].update(body)
            return 200, {"id": int(object_id)}
        if object_id:
            return 200, store[int(object_id)]
        listing = [{"id": i, **o} for i, o in store.items()]
        return 200, {"data": listing} if kind == "database" else listing


@pytest.fixture
def fake():
    state = FakeMetabase()

    class Handler(BaseHTTPRequestHandler):
        def _serve(self):
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length)) if length else {}
            authorised = self.headers.get("X-Metabase-Session") == "session-1"
            status, payload = state.handle(self.command, self.path, body, authorised)
            self.send_response(status)
            self.end_headers()
            self.wfile.write(json.dumps(payload).encode())

        do_GET = do_POST = do_PUT = _serve

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    state.url = f"http://127.0.0.1:{server.server_port}"
    yield state
    server.shutdown()


def run(fake: FakeMetabase, spec: dict = SPEC) -> int:
    client = Metabase(fake.url)
    client.wait_until_healthy(timeout=5)
    client.sign_in("admin@example.com", PASSWORD)
    return provision(client, spec, WAREHOUSE)


def names(fake: FakeMetabase, kind: str) -> list[str]:
    return sorted(o["name"] for o in fake.objects[kind].values())


def test_fresh_instance_gets_the_whole_dashboard(fake):
    dashboard = fake.objects["dashboard"][run(fake)]
    assert fake.password == PASSWORD
    assert names(fake, "database") == ["Credit warehouse"]
    assert [d["engine"] for d in fake.objects["database"].values()] == ["clickhouse"]
    assert names(fake, "card") == sorted(q["name"] for q in SPEC["questions"])
    [database_id] = fake.objects["database"]
    assert {c["dataset_query"]["database"] for c in fake.objects["card"].values()} == {database_id}
    assert {d["card_id"] for d in dashboard["dashcards"]} == set(fake.objects["card"])


def test_rerun_updates_in_place_without_duplicates(fake):
    first = run(fake)
    before = json.loads(json.dumps(fake.objects))
    assert run(fake) == first
    assert json.loads(json.dumps(fake.objects)) == before


def test_spec_changes_reach_existing_objects(fake):
    run(fake)
    changed = json.loads(json.dumps(SPEC))
    changed["questions"][0]["sql"] = "SELECT 42"
    dashboard_id = run(fake, changed)
    queries = [c["dataset_query"]["native"]["query"] for c in fake.objects["card"].values()]
    assert queries.count("SELECT 42") == 1
    assert len(queries) == len(SPEC["questions"])
    assert len(fake.objects["dashboard"][dashboard_id]["dashcards"]) == len(queries)


def test_wrong_password_on_an_existing_instance_fails(fake):
    fake.password = "something-else"
    with pytest.raises(MetabaseError, match="401"):
        run(fake)


def test_dashcards_do_not_overlap_and_fit_the_grid():
    cells: set[tuple[int, int]] = set()
    for question in SPEC["questions"]:
        row, col, width, height = question["position"]
        assert col + width <= 24
        area = {(r, c) for r in range(row, row + height) for c in range(col, col + width)}
        assert not area & cells, question["name"]
        cells |= area


def test_warehouse_connection_comes_from_the_clickhouse_environment(monkeypatch):
    for name, value in {
        "CLICKHOUSE_HOST": "clickhouse",
        "CLICKHOUSE_USER": "bi",
        "CLICKHOUSE_PASSWORD": "x",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("CLICKHOUSE_PORT", raising=False)
    assert warehouse_details() == WAREHOUSE | {"ssl": False}


def test_gold_is_created_before_metabase_connects():
    """On a new installation dbt has not run yet, and Metabase refuses a missing database."""
    received = []

    class ClickHouse(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"])).decode()
            received.append((body, self.headers["X-ClickHouse-User"]))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), ClickHouse)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        ensure_database(WAREHOUSE | {"host": "127.0.0.1", "port": server.server_port})
    finally:
        server.shutdown()
        server.server_close()
    assert received == [("CREATE DATABASE IF NOT EXISTS gold", "bi")]
