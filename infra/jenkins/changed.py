"""Which test suites and images a change affects.

python infra/jenkins/changed.py --base <commit>    # prints {"components": [...], "images": [...]}
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
from collections.abc import Iterable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPONENTS = (
    "data", "orchestration", "ml", "features", "streaming", "agents", "analytics", "integration", "infra",
)  # fmt: skip
IMAGES = {
    "credit-ml": "ai_platform/ml/Dockerfile",
    "credit-scorer": "ai_platform/serving/Dockerfile",
    "credit-agents": "ai_platform/agents/Dockerfile",
    "credit-analytics": "ai_platform/analytics/Dockerfile",
    "credit-features": "ai_platform/features/Dockerfile",
    "credit-airflow": "infra/docker/airflow.Dockerfile",
    "credit-data-platform": "infra/docker/data-platform.Dockerfile",
    "credit-streaming": "infra/docker/streaming.Dockerfile",
    "credit-flink-job": "infra/docker/flink.Dockerfile",
    "credit-kafka-connect": "infra/docker/kafka-connect.Dockerfile",
}
# A change here can affect every suite.
EVERYTHING = ("versions.yaml", "Makefile", "Jenkinsfile", "pytest.ini")
# Path prefix -> suites besides "infra", which always runs. The first match wins.
RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("data_platform/metadata/", ("orchestration",)),
    ("data_platform/contracts/", ("data", "ml", "features", "streaming", "agents", "integration")),
    ("data_platform/orchestration/", ("orchestration",)),
    # The analytics image copies the Metabase publisher.
    ("data_platform/bi/", ("orchestration", "analytics")),
    ("data_platform/streaming/", ("streaming", "agents", "orchestration", "integration")),
    ("tests/streaming/", ("streaming", "integration")),
    ("infra/kubernetes/streaming/", ("streaming",)),
    ("data_platform/", ("data", "orchestration", "streaming", "integration")),
    ("tests/data_platform/", ("data", "streaming", "integration")),
    ("tests/orchestration/", ("orchestration",)),
    ("infra/docker/", ("orchestration", "streaming")),
    ("ai_platform/analytics/", ("analytics",)),
    ("tests/analytics/", ("analytics",)),
    # semantic-mcp (data) serves through the agents' HTTP shell; the analytics tests run their fake on it.
    ("ai_platform/agents/server.py", ("data", "agents", "analytics", "integration")),
    ("ai_platform/agents/settings.py", ("data", "agents", "analytics", "integration")),
    ("ai_platform/agents/__init__.py", ("data", "agents", "analytics", "integration")),
    # load-policies (data) reads the corpus and its chunker.
    ("ai_platform/agents/rag/", ("data", "agents", "integration")),
    ("ai_platform/agents/", ("agents", "integration")),
    ("tests/agents/", ("agents", "integration")),
    ("infra/kubernetes/agents/", ("agents", "integration")),
    ("infra/kubernetes/agent-gateway/", ("agents", "integration")),
    ("infra/kubernetes/llm-gateway/", ("agents", "integration")),
    ("infra/helm/kagent/", ("agents",)),
    ("ai_platform/ml/contract.py", ("ml", "features", "orchestration", "agents", "integration")),
    ("ai_platform/ml/", ("ml", "orchestration", "integration")),
    # The transformer and the agents' tool read the online store with these.
    ("ai_platform/features/names.py", ("ml", "features", "orchestration", "agents", "integration")),
    ("ai_platform/features/online.py", ("ml", "features", "orchestration", "agents", "integration")),
    ("ai_platform/features/", ("features", "orchestration", "integration")),
    ("tests/features/", ("features", "integration")),
    # The agents' tests compare their score model with the transformer's.
    ("ai_platform/serving/transformer.py", ("ml", "agents", "integration")),
    ("ai_platform/serving/", ("ml", "integration")),
    ("ai_platform/__init__.py", ("data", "ml", "features", "agents", "analytics", "integration")),
    ("tests/ml/", ("ml",)),
    ("tests/integration/", ("integration",)),
)


def components(changed: Iterable[str]) -> list[str]:
    found = {"infra"}
    for path in changed:
        if path in EVERYTHING:
            return list(COMPONENTS)
        found.update(next((suites for prefix, suites in RULES if path.startswith(prefix)), ()))
    return [name for name in COMPONENTS if name in found]


def sources(dockerfile: str) -> list[str]:
    """The Dockerfile and the repository paths it copies into its image."""
    text = (ROOT / dockerfile).read_text()
    lines = re.findall(r"^COPY (?!.*--from)(?:--\S+ )*(.+) \S+$", text, re.MULTILINE)
    return [dockerfile, *(source.rstrip("/") for line in lines for source in line.split())]


def images(changed: Iterable[str]) -> list[str]:
    changed = list(changed)
    return [
        name
        for name, dockerfile in IMAGES.items()
        if any(
            path == source or path.startswith(source + "/")
            for source in sources(dockerfile)
            for path in changed
        )
    ]


def changed_files(base: str) -> list[str]:
    """Files differing from ``base``; every tracked file when there is no usable base."""
    known = base and not subprocess.run(
        ["git", "cat-file", "-e", f"{base}^{{commit}}"], cwd=ROOT, check=False
    ).returncode
    command = ["git", "diff", "--name-only", "--no-renames", base] if known else ["git", "ls-files"]
    return subprocess.run(
        command, cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout.splitlines()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="")
    files = changed_files(parser.parse_args().base)
    print(json.dumps({"components": components(files), "images": images(files)}))


if __name__ == "__main__":
    main()
