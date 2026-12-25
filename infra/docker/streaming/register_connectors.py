"""Create or update the connectors of a Strimzi KafkaConnector manifest over the Connect REST API.

The compose stack thereby runs the same connector configuration as the cluster.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.request
from pathlib import Path

import yaml


def connector_config(resource: dict) -> dict[str, str]:
    spec = resource["spec"]
    config = {"connector.class": spec["class"], "tasks.max": spec["tasksMax"], **spec["config"]}
    # Connect takes strings; booleans keep their JSON spelling.
    return {k: v if isinstance(v, str) else json.dumps(v) for k, v in config.items()}


def register(manifest: Path, url: str) -> list[str]:
    names = []
    for resource in yaml.safe_load_all(manifest.read_text()):
        name = resource["metadata"]["name"]
        request = urllib.request.Request(
            f"{url}/connectors/{name}/config",
            data=json.dumps(connector_config(resource)).encode(),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        with urllib.request.urlopen(request, timeout=60):
            names.append(name)
    return names


if __name__ == "__main__":
    print(register(Path(sys.argv[1]), os.environ["KAFKA_CONNECT_URL"]))
