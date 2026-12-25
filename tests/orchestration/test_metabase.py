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
    ensure_publisher,
    provision,
    publish_dashboard,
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
    "card": {"name", "collection_id", "display", "visualization_settings", "dataset_query",
             "description", "archived"},
    "dashboard": {"name", "description", "collection_id", "dashcards"},
    "user": {"email", "first_name", "last_name", "password"},
    "permissions": {"name", "group_id", "user_id", "revision", "groups"},
}
PUBLISHER = ("publisher@example.com", "An0ther-test-password")


class FakeMetabase:
    def __init__(self) -> None:
        self.ids = count(1)
        self.password: str | None = None
        self.objects: dict[str, dict[int, dict]] = {
            kind: {} for kind in ("database", "collection", "card", "dashboard")
        }
        self.users: dict[int, dict] = {}
        self.groups = {1: "All Users", 2: "Administrators"}
        self.members: dict[str, list] = {}
        # A fresh instance: everybody may write everywhere and query every database.
        self.graphs = {
            "collection": {"revision": 1, "groups": {"1": {"root": "write"}}},
            "data": {"revision": 0, "groups": {"1": {}}},
        }
        self.writes: list[str] = []

    def permissions(self, method: str, path: str, body: dict):
        if path == "/api/permissions/group":
            if method == "POST":
                new_id = next(self.ids) + 2
                self.groups[new_id] = body["name"]
                return 200, {"id": new_id}
            return 200, [{"id": i, "name": name} for i, name in self.groups.items()]
        if path == "/api/permissions/membership":
            if method == "POST":
                self.members.setdefault(str(body["user_id"]), []).append(body)
            return 200, self.members
        graph = self.graphs["collection" if "collection" in path else "data"]
        if method == "PUT":
            assert body["revision"] == graph["revision"], "stale permission graph"
            graph["revision"] += 1
            self.writes.append(path)
            for group, rights in body["groups"].items():
                current = graph["groups"].setdefault(group, {})
                current.update(rights)
                # Metabase omits "none" collections from what it returns.
                for key in [k for k, v in current.items() if v == "none"]:
                    del current[key]
        elif "collection" in path:
            everyone = graph["groups"]["1"]
            for collection_id in self.objects["collection"]:
                everyone.setdefault(str(collection_id), "write")
        return 200, json.loads(json.dumps(graph))

    def user(self, method: str, path: str, body: dict):
        if method == "POST":
            new_id = next(self.ids)
            self.users[new_id] = {"is_superuser": False, "is_active": True, "password": None} | body
            return 200, {"id": new_id}
        if method == "PUT":
            self.users[int(path.split("/")[3])]["password"] = body["password"]
            self.writes.append(path)
            return 204, None
        return 200, {"data": [{"id": i, **u} for i, u in self.users.items()]}

    def handle(self, method: str, path: str, body: dict, authorised: bool):
        path, _, _query = path.partition("?")
        if method in ("POST", "PUT"):
            kind = "permissions" if path.endswith("/graph") else path.split("/")[2]
            unknown = set(body) - FIELDS[kind]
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
            known = {u["email"]: u["password"] for u in self.users.values()}
            ok = body["password"] == known.get(body["username"], self.password)
            return (200, {"id": "session-1"}) if ok else (401, {})
        if not authorised:
            return 401, {}
        if path.startswith(("/api/permissions/", "/api/collection/graph")):
            return self.permissions(method, path, body)
        if path == "/api/user" or path.startswith("/api/user/"):
            return self.user(method, path, body)
        if match := re.fullmatch(r"/api/collection/(\d+)/items", path):
            collection_id = int(match[1])
            data = [
                {"id": i, "name": o["name"], "model": kind, "description": o.get("description")}
                for kind in ("card", "dashboard")
                for i, o in self.objects[kind].items()
                if o["collection_id"] == collection_id and not o.get("archived")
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


def test_metabase_signs_in_to_the_warehouse_with_the_reader_account(monkeypatch):
    for name, value in {
        "CLICKHOUSE_HOST": "clickhouse",
        "CLICKHOUSE_USER": "owner",
        "CLICKHOUSE_PASSWORD": "y",
        "CLICKHOUSE_READER_USER": "bi",
        "CLICKHOUSE_READER_PASSWORD": "x",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("CLICKHOUSE_PORT", raising=False)
    assert warehouse_details() == WAREHOUSE | {"ssl": False}
    assert warehouse_details("CLICKHOUSE")["user"] == "owner"
    # Never the owner's account by default.
    monkeypatch.delenv("CLICKHOUSE_READER_PASSWORD")
    with pytest.raises(KeyError):
        warehouse_details()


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


DATABASE = SPEC["database"]


def admin(fake: FakeMetabase) -> Metabase:
    run(fake)
    client = Metabase(fake.url)
    client.sign_in("admin@example.com", PASSWORD)
    return client


def analysis(name: str, *cards: str) -> dict:
    return {
        "database": DATABASE,
        "collection": {"name": "Analyses"},
        "dashboard": {"name": name, "description": "approved"},
        "questions": [
            {"name": card, "display": "table", "position": [0, 6 * i, 6, 3], "sql": f"SELECT {i}"}
            for i, card in enumerate(cards)
        ],
    }


def test_publisher_may_only_curate_analyses(fake):
    client = admin(fake)
    ensure_publisher(client, DATABASE, *PUBLISHER)
    collections = {o["name"]: str(i) for i, o in fake.objects["collection"].items()}
    analyses, risk = collections["Analyses"], collections["Credit risk"]
    [group] = [str(i) for i, name in fake.groups.items() if name == "analytics-publisher"]
    graph = fake.graphs["collection"]["groups"]
    assert graph[group] == {analyses: "write"}
    # "All Users" adds to what the publisher may do, so it only reads.
    assert graph["1"] == {"root": "read", risk: "read", analyses: "read"}
    [database_id] = map(str, fake.objects["database"])
    data = fake.graphs["data"]["groups"][group]
    assert data[database_id]["create-queries"] == "query-builder-and-native"
    [user] = fake.users.values()
    assert user["password"] == PUBLISHER[1] and not user["is_superuser"]
    assert [m["group_id"] for m in fake.members[str(next(iter(fake.users)))]] == [int(group)]


def test_publisher_setup_is_idempotent_and_follows_a_new_password(fake):
    client = admin(fake)
    ensure_publisher(client, DATABASE, *PUBLISHER)
    writes, members = list(fake.writes), json.dumps(fake.members)
    ensure_publisher(client, DATABASE, *PUBLISHER)
    assert fake.writes == writes and json.dumps(fake.members) == members
    assert len(fake.users) == 1 and names(fake, "collection") == ["Analyses", "Credit risk"]
    ensure_publisher(client, DATABASE, PUBLISHER[0], "Rotated-pass-1")
    assert [u["password"] for u in fake.users.values()] == ["Rotated-pass-1"]


def test_an_administrator_is_never_turned_into_the_publisher(fake):
    client = admin(fake)
    fake.users[99] = {"email": PUBLISHER[0], "is_superuser": True, "is_active": True,
                      "password": "x"}  # fmt: skip
    with pytest.raises(MetabaseError, match="administrator"):
        ensure_publisher(client, DATABASE, *PUBLISHER)


def test_publishing_twice_updates_one_dashboard(fake):
    client = admin(fake)
    ensure_publisher(client, DATABASE, *PUBLISHER)
    spec = analysis("Risk [a1]", "By income", "By contract")
    first = publish_dashboard(client, spec, DATABASE, "Analyses")
    before = json.dumps(fake.objects, sort_keys=True)
    assert publish_dashboard(client, spec, DATABASE, "Analyses") == first
    assert json.dumps(fake.objects, sort_keys=True) == before
    assert first["url_path"] == f"/dashboard/{first['dashboard_id']}"
    assert len(first["card_ids"]) == 2
    # Another analysis with the same card titles gets cards of its own.
    other = publish_dashboard(client, analysis("Risk [a2]", "By income"), DATABASE, "Analyses")
    assert not set(other["card_ids"]) & set(first["card_ids"])
    # A card dropped from the spec leaves the dashboard and is archived.
    again = publish_dashboard(client, analysis("Risk [a1]", "By income"), DATABASE, "Analyses")
    assert again["card_ids"] == first["card_ids"][:1]
    assert fake.objects["card"][first["card_ids"][1]]["archived"]
    assert not fake.objects["card"][other["card_ids"][0]].get("archived")


@pytest.mark.parametrize(
    ("database", "collection", "message"),
    [("Nowhere", "Analyses", "no database"), (DATABASE, "Nowhere", "no collection")],
)
def test_publishing_needs_the_database_and_collection(fake, database, collection, message):
    client = admin(fake)
    with pytest.raises(MetabaseError, match=message):
        publish_dashboard(client, analysis("x", "y"), database, collection)
