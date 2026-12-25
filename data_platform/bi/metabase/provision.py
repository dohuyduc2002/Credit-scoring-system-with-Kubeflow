"""Idempotently create the Metabase dashboard described in dashboard.yaml through the REST API.

``python -m data_platform.bi.metabase.provision``. Environment: METABASE_URL,
METABASE_ADMIN_EMAIL, METABASE_ADMIN_PASSWORD and CLICKHOUSE_HOST/PORT/USER/PASSWORD (the
warehouse as Metabase reaches it). Objects are matched by name, so reruns update in place.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import yaml

SPEC_PATH = Path(__file__).with_name("dashboard.yaml")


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


def provision(client: Metabase, spec: dict[str, Any], warehouse: dict[str, Any]) -> int:
    """Apply the spec and return the dashboard id."""
    databases = client.request("GET", "/api/database")["data"]
    # The ClickHouse driver ships with Metabase.
    database = {"name": spec["database"], "engine": "clickhouse", "details": warehouse}
    database_id = _upsert(client, "/api/database", _find(databases, spec["database"]), database)

    collections = client.request("GET", "/api/collection")
    collection = _find(collections, spec["collection"]["name"])
    collection_id = (
        collection["id"]
        if collection
        else client.request("POST", "/api/collection", spec["collection"])["id"]
    )
    items = client.request(
        "GET", f"/api/collection/{collection_id}/items?models=card&models=dashboard"
    )["data"]
    cards = [i for i in items if i["model"] == "card"]
    dashboards = [i for i in items if i["model"] == "dashboard"]

    positions = {}
    for question in spec["questions"]:
        card = {
            "name": question["name"],
            "collection_id": collection_id,
            "display": question["display"],
            "visualization_settings": question.get("visualization_settings", {}),
            "dataset_query": {
                "type": "native",
                "native": {"query": question["sql"]},
                "database": database_id,
            },
        }
        card_id = _upsert(client, "/api/card", _find(cards, question["name"]), card)
        positions[card_id] = question["position"]

    name = spec["dashboard"]["name"]
    existing = _find(dashboards, name)
    dashboard_id = (
        existing["id"]
        if existing
        else client.request(
            "POST", "/api/dashboard", {**spec["dashboard"], "collection_id": collection_id}
        )["id"]
    )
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
    client.request(
        "PUT", f"/api/dashboard/{dashboard_id}", {**spec["dashboard"], "dashcards": dashcards}
    )
    return dashboard_id


def warehouse_details() -> dict[str, Any]:
    env = os.environ
    return {
        "host": env["CLICKHOUSE_HOST"],
        "port": int(env.get("CLICKHOUSE_PORT", "8123")),
        "user": env["CLICKHOUSE_USER"],
        "password": env["CLICKHOUSE_PASSWORD"],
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
    env = os.environ
    warehouse = warehouse_details()
    ensure_database(warehouse)
    client = Metabase(env["METABASE_URL"])
    client.wait_until_healthy()
    client.sign_in(env["METABASE_ADMIN_EMAIL"], env["METABASE_ADMIN_PASSWORD"])
    dashboard_id = provision(client, yaml.safe_load(SPEC_PATH.read_text()), warehouse)
    print(json.dumps({"dashboard_id": dashboard_id}))


if __name__ == "__main__":
    main()
