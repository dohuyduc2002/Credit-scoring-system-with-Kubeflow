"""Local paths, file:// URIs and s3:// URIs behind one pyarrow filesystem interface."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path
from urllib.parse import urlsplit

from pyarrow import fs


def resolve(location: str) -> tuple[fs.FileSystem, str]:
    """Return (filesystem, path). S3 uses S3_ENDPOINT_URL and the usual AWS_* credentials."""
    if location.startswith("s3://"):
        endpoint = os.environ.get("S3_ENDPOINT_URL")
        options: dict[str, object] = {"region": os.environ.get("AWS_REGION", "us-east-1")}
        if endpoint:
            parts = urlsplit(endpoint)
            options |= {"endpoint_override": parts.netloc, "scheme": parts.scheme}
        return fs.S3FileSystem(**options), location.removeprefix("s3://").rstrip("/")
    return fs.LocalFileSystem(), str(Path(location.removeprefix("file://")).resolve())


def read_bytes(filesystem: fs.FileSystem, path: str) -> bytes:
    with filesystem.open_input_stream(path) as stream:
        return stream.readall()


def write_bytes(filesystem: fs.FileSystem, path: str, data: bytes) -> None:
    with filesystem.open_output_stream(path) as stream:
        stream.write(data)


def sha256_of(filesystem: fs.FileSystem, path: str) -> str:
    digest = hashlib.sha256()
    with filesystem.open_input_stream(path) as stream:
        while chunk := stream.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def exists(filesystem: fs.FileSystem, path: str) -> bool:
    return filesystem.get_file_info(path).type != fs.FileType.NotFound
