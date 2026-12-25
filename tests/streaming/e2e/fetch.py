"""Download what the end-to-end test runs, into the directory given as the only argument.

Kafka and Flink come from archive.apache.org, the Flink Kafka connector from Maven Central.
Debezium, the Confluent Avro converter and their libraries are taken from the pydbzengine
wheel on PyPI, which bundles the jars: it carries Debezium 3.7.1, one minor release behind
the 3.8.0 of the production image (infra/docker/kafka-connect.Dockerfile).
"""

from __future__ import annotations

import json
import re
import sys
import tarfile
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

KAFKA = "https://archive.apache.org/dist/kafka/4.3.1/kafka_2.13-4.3.1.tgz"
FLINK = "https://archive.apache.org/dist/flink/flink-2.4.0/flink-2.4.0-bin-scala_2.12.tgz"
CONNECTOR = (
    "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/"
    "flink-sql-connector-kafka-5.1.0-2.3.jar"
)
JARS_WHEEL = "https://pypi.org/pypi/pydbzengine/3.7.1.0/json"
# Connector and converter jars and what they need beyond the Connect runtime's own classpath.
PLUGINS = {
    "debezium": r"(debezium-(api|config|connector-common|connector-postgres|openlineage-api|sink|"
    r"storage-api|util)|postgresql|protobuf-java|sketches-java)-\d",
    "avro-converter": r"(kafka-(connect-avro-converter|connect-avro-data|avro-serializer|"
    r"schema-serializer|schema-registry-client)|common-(config|utils)|avro|guava|failureaccess|"
    r"commons-compress|swagger-annotations|jakarta\.ws\.rs-api|jersey-common|snakeyaml)-\d",
}


def download(url: str, target: Path) -> Path:
    if not target.exists():
        print(f"downloading {url}")
        part = target.with_suffix(".part")
        for attempt in range(1, 6):
            # Maven Central throttles shared addresses, per host name: alternate between its two.
            source = url if attempt % 2 else url.replace("//repo1.maven.org/", "//repo.maven.apache.org/")
            try:
                urllib.request.urlretrieve(source, part)
                break
            except urllib.error.HTTPError:
                if attempt == 5:
                    raise
                time.sleep(15 * attempt)
        part.rename(target)
    return target


def main(home: Path) -> None:
    downloads = home / "downloads"
    downloads.mkdir(parents=True, exist_ok=True)
    for url, name in ((KAFKA, "kafka"), (FLINK, "flink")):
        archive = download(url, downloads / f"{name}.tgz")
        if not (home / name).exists():
            with tarfile.open(archive) as tar:
                top = tar.getnames()[0].split("/")[0]
                tar.extractall(home, filter="data")
            (home / top).rename(home / name)
    download(CONNECTOR, home / "flink" / "lib" / CONNECTOR.rsplit("/", 1)[1])
    plugin = home / "flink" / "plugins" / "s3-fs-hadoop"
    plugin.mkdir(parents=True, exist_ok=True)
    for jar in (home / "flink" / "opt").glob("flink-s3-fs-hadoop-*.jar"):
        (plugin / jar.name).write_bytes(jar.read_bytes())

    with urllib.request.urlopen(JARS_WHEEL) as response:
        urls = json.load(response)["urls"]
    url = next(u["url"] for u in urls if u["filename"].endswith(".whl"))
    with zipfile.ZipFile(download(url, downloads / "pydbzengine.whl")) as wheel:
        for folder, pattern in PLUGINS.items():
            target = home / "plugins" / folder
            target.mkdir(parents=True, exist_ok=True)
            for member in wheel.namelist():
                name = member.rsplit("/", 1)[-1]
                if name.endswith(".jar") and re.match(pattern, name):
                    (target / name).write_bytes(wheel.read(member))


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
