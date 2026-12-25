"""A small in-memory server for the part of the Confluent Schema Registry API that the Avro
converter and the job use. It stands in for cp-schema-registry, which cannot be run here; it
does not check compatibility."""

from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Store:
    def __init__(self) -> None:
        self.schemas: list[str] = []
        self.subjects: dict[str, list[int]] = {}
        self.lock = threading.Lock()

    def register(self, subject: str, schema: str) -> int:
        with self.lock:
            if schema not in self.schemas:
                self.schemas.append(schema)
            schema_id = self.schemas.index(schema) + 1
            versions = self.subjects.setdefault(subject, [])
            if schema_id not in versions:
                versions.append(schema_id)
            return schema_id


def serve(port: int) -> ThreadingHTTPServer:
    store = Store()

    class Handler(BaseHTTPRequestHandler):
        def reply(self, body: object, status: int = 200) -> None:
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/vnd.schemaregistry.v1+json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def missing(self) -> None:
            self.reply({"error_code": 40403, "message": "not found"}, 404)

        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            parts = self.path.split("?")[0].strip("/").split("/")
            if len(parts) == 3 and parts[0] == "subjects" and parts[2] == "versions":
                self.reply({"id": store.register(parts[1], body["schema"])})
            elif len(parts) == 2 and parts[0] == "subjects":
                if body["schema"] not in store.schemas:
                    return self.missing()
                schema_id = store.schemas.index(body["schema"]) + 1
                versions = store.subjects.get(parts[1], [])
                if schema_id not in versions:
                    return self.missing()
                self.reply({"subject": parts[1], "id": schema_id, "schema": body["schema"],
                            "version": versions.index(schema_id) + 1})  # fmt: skip
            else:
                self.missing()

        def do_GET(self) -> None:
            parts = self.path.split("?")[0].strip("/").split("/")
            if parts[:2] == ["schemas", "ids"] and 0 < int(parts[2]) <= len(store.schemas):
                self.reply({"schema": store.schemas[int(parts[2]) - 1]})
            elif parts == ["subjects"]:
                self.reply(sorted(store.subjects))
            else:
                self.missing()

        def log_message(self, *args) -> None:
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


if __name__ == "__main__":
    serve(int(sys.argv[1])).serve_forever()
