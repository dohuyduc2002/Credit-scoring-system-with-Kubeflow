"""Confluent wire format (magic 0, 4-byte schema id, Avro body) and the registry calls it needs.

Shared by the Flink job and the feature writer. A payload that cannot be decoded raises
DecodeError (it goes to the dead-letter topic); an unreachable registry raises OSError (the
caller fails and retries, so good records are never dead-lettered during an outage).
"""

from __future__ import annotations

import io
import json
import struct
import urllib.error
import urllib.request
from functools import cache
from pathlib import Path

import fastavro

SCHEMA_DIR = Path(__file__).parent / "schemas"
_HEADER = struct.Struct(">bI")


class DecodeError(ValueError):
    """The bytes are not a valid record of a registered schema."""


@cache
def schema_text(name: str) -> str:
    return (SCHEMA_DIR / f"{name}.avsc").read_text()


class Registry:
    def __init__(self, url: str) -> None:
        self.url = url.rstrip("/")
        self._by_id: dict[int, object] = {}
        self._ids: dict[tuple[str, str], int] = {}

    def _call(self, path: str, body: dict | None = None) -> dict:
        request = urllib.request.Request(
            self.url + path,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        )
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)

    def register(self, subject: str, schema: str) -> int:
        key = (subject, schema)
        if key not in self._ids:
            reply = self._call(f"/subjects/{subject}/versions", {"schema": schema})
            self._ids[key] = reply["id"]
        return self._ids[key]

    def _schema(self, schema_id: int) -> object:
        if schema_id not in self._by_id:
            try:
                text = self._call(f"/schemas/ids/{schema_id}")["schema"]
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    raise DecodeError(f"unknown schema id {schema_id}") from error
                raise
            self._by_id[schema_id] = fastavro.parse_schema(json.loads(text))
        return self._by_id[schema_id]

    def encode(self, topic: str, name: str, record: dict) -> bytes:
        schema_id = self.register(f"{topic}-value", schema_text(name))
        buffer = io.BytesIO()
        buffer.write(_HEADER.pack(0, schema_id))
        fastavro.schemaless_writer(buffer, self._schema(schema_id), record)
        return buffer.getvalue()

    def decode(self, payload: bytes | None) -> dict:
        if payload is None or len(payload) <= _HEADER.size:
            raise DecodeError("payload is empty or shorter than the Confluent header")
        magic, schema_id = _HEADER.unpack_from(payload)
        if magic != 0:
            raise DecodeError(f"magic byte is {magic}, not 0")
        schema = self._schema(schema_id)
        body = io.BytesIO(payload[_HEADER.size :])
        try:
            record = fastavro.schemaless_reader(body, schema, None)
        except Exception as error:  # fastavro raises many types on corrupt input
            raise DecodeError(f"invalid Avro body: {type(error).__name__}: {error}") from error
        if body.read(1):
            raise DecodeError("bytes left over after the Avro record")
        return record
