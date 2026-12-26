"""Stands in for Feast's /push endpoint with the one rule that matters to the writer: a row
whose event_timestamp is not after the stored one for its applicant is silently dropped, per
push source (verified against Feast 0.69 with Redis by the owner of ai_platform/features)."""

from __future__ import annotations

import json
import sys
import threading
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class OnlineStore:
    def __init__(self) -> None:
        self.rows: dict[str, dict[int, dict]] = {}  # by push source, then applicant
        self.lock = threading.Lock()

    def push(self, feed, rows: list[dict]) -> None:
        """What the writer calls (data_platform.streaming.writer.FeatureStore)."""
        self.put(feed.push_source, rows)

    def put(self, source: str, rows: list[dict]) -> None:
        with self.lock:
            stored = self.rows.setdefault(source, {})
            for row in rows:
                held = stored.get(row["sk_id_curr"])
                if held is None or row["event_timestamp"] > held["event_timestamp"]:
                    stored[row["sk_id_curr"]] = dict(row)


def serve(port: int) -> ThreadingHTTPServer:
    store = OnlineStore()

    class Handler(BaseHTTPRequestHandler):
        def reply(self, body: object) -> None:
            data = json.dumps(body, default=str).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            source = body["push_source_name"]
            assert source in ("applicant_application_push", "applicant_bureau_push")
            assert body["to"] == "online"
            columns = body["df"]
            rows = [dict(zip(columns, values, strict=True)) for values in zip(*columns.values())]
            for row in rows:
                row["event_timestamp"] = datetime.fromisoformat(row["event_timestamp"])
            store.put(source, rows)
            self.reply({})

        def do_GET(self) -> None:  # /rows: what is online, for the test to read
            self.reply(store.rows)

        def log_message(self, *args) -> None:
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


if __name__ == "__main__":
    serve(int(sys.argv[1])).serve_forever()
