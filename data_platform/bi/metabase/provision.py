"""Idempotently create the Metabase dashboard described in dashboard.yaml through the REST API.

``python -m data_platform.bi.metabase.provision``. Environment: METABASE_URL,
METABASE_ADMIN_EMAIL, METABASE_ADMIN_PASSWORD, CLICKHOUSE_HOST/PORT/USER/PASSWORD (to create the
database gold) and CLICKHOUSE_READER_USER/PASSWORD: Metabase signs in with this read-only account,
because whoever may write a question may write any SQL. With METABASE_PUBLISHER_EMAIL and METABASE_PUBLISHER_PASSWORD
it also creates the account that publishes analyses into the collection "Analyses"
(publish_dashboard). Objects are matched by name, so reruns update in place.
"""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import yaml

log = logging.getLogger(__name__)
SPEC_PATH = Path(__file__).with_name("dashboard.yaml")
ANALYSES = {"name": "Analyses", "description": "Dashboards of approved analyses."}
PUBLISHER_GROUP = "analytics-publisher"
ALL_USERS = "1"  # Metabase's built-in group: every account is in it


class MetabaseError(RuntimeError):
    pass


class Metabase:
    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/")
        self.session: str | None = None

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        headers = {"Content-Type": "application/json"}
        if self.session:
            headers["X-Metabase-Session"] = self.session
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.url + path, data, headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                payload = response.read()
        except urllib.error.HTTPError as error:
            detail = error.read().decode(errors="replace")[:500]
            raise MetabaseError(f"{method} {path}: HTTP {error.code} {detail}") from error
        return json.loads(payload) if payload else None

    def wait_until_healthy(self, timeout: float = 300, interval: float = 3) -> None:
        deadline = time.monotonic() + timeout
        while True:
            try:
                if self.request("GET", "/api/health")["status"] == "ok":
                    return
            except (MetabaseError, urllib.error.URLError, ConnectionError):
                pass
            if time.monotonic() >= deadline:
                raise MetabaseError(f"{self.url} did not become healthy in {timeout:.0f}s")
            time.sleep(interval)

    def sign_in(self, email: str, password: str) -> None:
        """Create the first admin on a fresh instance, otherwise log in."""
        properties = self.request("GET", "/api/session/properties")
        if properties["has-user-setup"]:
            body = {"username": email, "password": password}
            self.session = self.request("POST", "/api/session", body)["id"]
            return
        body = {
            "token": properties["setup-token"],
            "user": {
                "email": email,
                "password": password,
                "first_name": "Data",
                "last_name": "Platform",
            },
            "prefs": {"site_name": "Credit platform"},
        }
        self.session = self.request("POST", "/api/setup", body)["id"]


def _find(items: list[dict[str, Any]], name: str) -> dict[str, Any] | None:
    return next((i for i in items if i["name"] == name and not i.get("archived")), None)


def _upsert(client: Metabase, path: str, found: dict[str, Any] | None, body: dict) -> int:
    if found:
        client.request("PUT", f"{path}/{found['id']}", body)
        return found["id"]
    return client.request("POST", path, body)["id"]


def _database_id(client: Metabase, name: str) -> int:
    found = _find(client.request("GET", "/api/database")["data"], name)
    if not found:
        raise MetabaseError(f"Metabase has no database named {name!r} that this account may use")
    return found["id"]


def _ensure_collection(client: Metabase, collection: dict[str, Any]) -> int:
    found = _find(client.request("GET", "/api/collection"), collection["name"])
    return found["id"] if found else client.request("POST", "/api/collection", collection)["id"]


def _items(client: Metabase, collection_id: int) -> tuple[list[dict], list[dict]]:
    """The cards and dashboards of a collection."""
    path = f"/api/collection/{collection_id}/items?models=card&models=dashboard"
    items = client.request("GET", path)["data"]
    return (
        [i for i in items if i["model"] == "card"],
        [i for i in items if i["model"] == "dashboard"],
    )


def _ensure_dashboard(
    client: Metabase, found: dict[str, Any] | None, dashboard: dict, collection_id: int
) -> int:
    if found:
        return found["id"]
    body = {**dashboard, "collection_id": collection_id}
    return client.request("POST", "/api/dashboard", body)["id"]


def _card(question: dict, database_id: int, collection_id: int, **extra: str) -> dict:
    return {
        "name": question["name"],
        "collection_id": collection_id,
        "display": question["display"],
        "visualization_settings": question.get("visualization_settings", {}),
        "dataset_query": {
            "type": "native",
            "native": {"query": question["sql"]},
            "database": database_id,
        },
        **extra,
    }


def _lay_out(client: Metabase, dashboard_id: int, dashboard: dict, positions: dict) -> None:
    current = client.request("GET", f"/api/dashboard/{dashboard_id}")["dashcards"]
    dashcard_ids = {d["card_id"]: d["id"] for d in current}
    dashcards = [
        # A negative id asks Metabase to create the dashcard; a known id keeps it.
        {
            "id": dashcard_ids.get(card_id, -index),
            "card_id": card_id,
            "row": row,
            "col": col,
            "size_x": size_x,
            "size_y": size_y,
        }
        for index, (card_id, (row, col, size_x, size_y)) in enumerate(positions.items(), 1)
    ]
    client.request("PUT", f"/api/dashboard/{dashboard_id}", {**dashboard, "dashcards": dashcards})


def provision(client: Metabase, spec: dict[str, Any], warehouse: dict[str, Any]) -> int:
    """Apply the spec and return the dashboard id."""
    databases = client.request("GET", "/api/database")["data"]
    # The ClickHouse driver ships with Metabase.
    database = {"name": spec["database"], "engine": "clickhouse", "details": warehouse}
    database_id = _upsert(client, "/api/database", _find(databases, spec["database"]), database)

    collection_id = _ensure_collection(client, spec["collection"])
    cards, dashboards = _items(client, collection_id)

    positions = {}
    for question in spec["questions"]:
        card = _card(question, database_id, collection_id)
        card_id = _upsert(client, "/api/card", _find(cards, question["name"]), card)
        positions[card_id] = question["position"]

    found = _find(dashboards, spec["dashboard"]["name"])
    dashboard_id = _ensure_dashboard(client, found, spec["dashboard"], collection_id)
    _lay_out(client, dashboard_id, spec["dashboard"], positions)
    return dashboard_id


def publish_dashboard(
    client: Metabase, spec: dict[str, Any], warehouse_name: str, collection: str
) -> dict[str, Any]:
    """Create or update the dashboard of a spec (the dashboard.yaml format) in an existing
    collection; needs no more than curate rights on it. Returns dashboard_id, card_ids, url_path.

    Two analyses may give their cards the same title, so a card belongs to the dashboard named
    in its description, not to whichever has that name in the collection.
    """
    database_id = _database_id(client, warehouse_name)
    found = _find(client.request("GET", "/api/collection"), collection)
    if not found:
        raise MetabaseError(f"no collection {collection!r} that this account may see")
    collection_id = found["id"]
    cards, dashboards = _items(client, collection_id)
    dashboard = spec["dashboard"]
    owner = f"Card of the dashboard {dashboard['name']}"
    own = [c for c in cards if c.get("description") == owner and not c.get("archived")]
    existing = _find(dashboards, dashboard["name"])
    dashboard_id = _ensure_dashboard(client, existing, dashboard, collection_id)

    positions = {}
    for question in spec["questions"]:
        card = _card(question, database_id, collection_id, description=owner)
        card_id = _upsert(client, "/api/card", _find(own, question["name"]), card)
        positions[card_id] = question["position"]
    _lay_out(client, dashboard_id, dashboard, positions)
    for card in own:
        if card["id"] not in positions:
            client.request("PUT", f"/api/card/{card['id']}", {"archived": True})
    return {
        "dashboard_id": dashboard_id,
        "card_ids": list(positions),
        "url_path": f"/dashboard/{dashboard_id}",
    }


def _ensure_user(client: Metabase, email: str, password: str) -> int:
    users = client.request("GET", "/api/user?status=all")["data"]
    found = next((u for u in users if u["email"].lower() == email.lower()), None)
    if found and found["is_superuser"]:
        raise MetabaseError("the publisher account must not be an administrator")
    if not found:
        body = {"email": email, "first_name": "Analytics", "last_name": "Publisher"}
        user_id = client.request("POST", "/api/user", body)["id"]
    else:
        user_id = found["id"]
        if not found["is_active"]:
            client.request("PUT", f"/api/user/{user_id}/reactivate")
    # Only a password that no longer works is replaced: a change ends the account's sessions.
    try:
        Metabase(client.url).sign_in(email, password)
    except MetabaseError:
        client.request("PUT", f"/api/user/{user_id}/password", {"password": password})
    return user_id


def ensure_publisher(client: Metabase, warehouse_name: str, email: str, password: str) -> None:
    """An account that can curate the collection "Analyses" and query the warehouse, no more.

    Every account is also in "All Users", whose rights add to the group's and by default include
    writing to every collection. That group is therefore lowered to reading collections and
    loses queries on Metabase's sample database. Run with an administrator's session.
    """
    analyses = str(_ensure_collection(client, ANALYSES))
    groups = client.request("GET", "/api/permissions/group")
    group = _find(groups, PUBLISHER_GROUP)
    group_id = (
        group["id"]
        if group
        else client.request("POST", "/api/permissions/group", {"name": PUBLISHER_GROUP})["id"]
    )

    user_id = _ensure_user(client, email, password)
    members = client.request("GET", "/api/permissions/membership").get(str(user_id), [])
    if group_id not in [m["group_id"] for m in members]:
        membership = {"group_id": group_id, "user_id": user_id}
        client.request("POST", "/api/permissions/membership", membership)

    graph = client.request("GET", "/api/collection/graph")
    everyone = graph["groups"][ALL_USERS]
    lowered = {key: "read" if value == "write" else value for key, value in everyone.items()}
    lowered[analyses] = "read"
    publisher = dict.fromkeys(everyone, "none") | {analyses: "write"}
    wanted = {ALL_USERS: lowered, str(group_id): publisher}
    # Metabase leaves "none" out of the graph it returns.
    if any(
        graph["groups"].get(key, {}).get(collection, "none") != level
        for key, levels in wanted.items()
        for collection, level in levels.items()
    ):
        body = {"revision": graph["revision"], "groups": wanted}
        client.request("PUT", "/api/collection/graph", body)

    databases = client.request("GET", "/api/database")["data"]
    warehouse = str(_database_id(client, warehouse_name))
    native = {"view-data": "unrestricted", "create-queries": "query-builder-and-native"}
    graph = client.request("GET", "/api/permissions/graph")
    wanted = {str(group_id): {warehouse: native}}
    for sample in (str(d["id"]) for d in databases if d.get("is_sample")):
        closed = {"view-data": "unrestricted", "create-queries": "no"}
        wanted[str(group_id)][sample] = closed
        wanted[ALL_USERS] = {sample: closed}
    current = graph["groups"]
    changed = {
        key: permissions
        for key, permissions in wanted.items()
        if any(
            current.get(key, {}).get(database, {}).get("create-queries", "no")
            != value["create-queries"]
            for database, value in permissions.items()
        )
    }
    if changed:
        body = {"revision": graph["revision"], "groups": changed}
        client.request("PUT", "/api/permissions/graph", body)


def warehouse_details(account: str = "CLICKHOUSE_READER") -> dict[str, Any]:
    env = os.environ
    return {
        "host": env["CLICKHOUSE_HOST"],
        "port": int(env.get("CLICKHOUSE_PORT", "8123")),
        "user": env[f"{account}_USER"],
        "password": env[f"{account}_PASSWORD"],
        "dbname": "gold",
        "ssl": False,
    }


def ensure_database(warehouse: dict[str, Any]) -> None:
    """Metabase refuses a connection to a missing database, and dbt creates gold on its first run."""
    request = urllib.request.Request(
        f"http://{warehouse['host']}:{warehouse['port']}/",
        f"CREATE DATABASE IF NOT EXISTS {warehouse['dbname']}".encode(),
        {"X-ClickHouse-User": warehouse["user"], "X-ClickHouse-Key": warehouse["password"]},
    )
    urllib.request.urlopen(request, timeout=30).close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    env = os.environ
    ensure_database(warehouse_details("CLICKHOUSE"))
    client = Metabase(env["METABASE_URL"])
    client.wait_until_healthy()
    client.sign_in(env["METABASE_ADMIN_EMAIL"], env["METABASE_ADMIN_PASSWORD"])
    spec = yaml.safe_load(SPEC_PATH.read_text())
    dashboard_id = provision(client, spec, warehouse_details())
    email, password = (env.get(f"METABASE_PUBLISHER_{k}") for k in ("EMAIL", "PASSWORD"))
    if email and password:
        ensure_publisher(client, spec["database"], email, password)
    else:
        log.info("METABASE_PUBLISHER_EMAIL or _PASSWORD unset: no publisher account")
    print(json.dumps({"dashboard_id": dashboard_id}))


if __name__ == "__main__":
    main()
