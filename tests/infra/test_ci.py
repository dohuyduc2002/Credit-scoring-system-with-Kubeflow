"""Change detection, the release script and the CI definitions."""

from __future__ import annotations

import json
import re
import subprocess

import changed
import pytest
import release
import yaml
from platform_repo import INFRA, ROOT, objects, render

ALL = list(changed.COMPONENTS)


@pytest.mark.parametrize(
    ("paths", "components", "images"),
    [
        (["ai_platform/agents/db.py"], ["agents", "integration", "infra"], ["credit-agents", "credit-airflow"]),
        (["ai_platform/serving/model.py"], ["ml", "integration", "infra"], ["credit-scorer", "credit-airflow"]),
        (["ai_platform/inference/app.py"], ["ml", "integration", "infra"], ["credit-api", "credit-airflow"]),
        (["data_platform/dbt/dbt_project.yml"], ["data", "orchestration", "streaming", "integration", "infra"],
         ["credit-airflow", "credit-data-platform", "credit-streaming"]),
        (["ai_platform/features/server.py"], ["orchestration", "features", "integration", "infra"],
         ["credit-features", "credit-airflow"]),
        (["data_platform/streaming/flink/job.py"], ["orchestration", "streaming", "agents", "integration", "infra"],
         ["credit-airflow", "credit-data-platform", "credit-streaming", "credit-flink-job"]),
        (["ai_platform/agents/rag/corpus/affordability.md"], ["data", "agents", "integration", "infra"],
         ["credit-agents", "credit-airflow", "credit-data-platform"]),
        (["ai_platform/agents/settings.py"], ["data", "agents", "analytics", "integration", "infra"],
         ["credit-agents", "credit-airflow", "credit-data-platform"]),
        (["ai_platform/analytics/graph.py"], ["analytics", "infra"], ["credit-analytics", "credit-airflow"]),
        (["infra/kubernetes/llm-gateway/config.json"], ["agents", "integration", "infra"], []),
        (["README.md"], ["infra"], []),
        (["versions.yaml"], ALL, []),
    ],
)  # fmt: skip
def test_changes_select_suites_and_images(paths, components, images):
    assert changed.components(paths) == components
    assert changed.images(paths) == images


def test_targets_with_real_servers_fail_when_a_test_is_skipped(tmp_path):
    makefile = (ROOT / "Makefile").read_text()
    for target in ("test-data", "test-orchestration", "test-features", "test-streaming", "test-agents",
                   "test-analytics", "test-integration"):
        recipe = re.search(rf"^{target}:.*\n((?:\t.*\n)+)", makefile, re.MULTILINE)[1]
        assert recipe.rstrip().endswith("$(NO_SKIPS)"), target
    (tmp_path / "Makefile").write_text(
        "SHELL := /bin/bash\n.SHELLFLAGS := -o pipefail -c\n"
        + re.search(r"^NO_SKIPS = .*$", makefile, re.MULTILINE)[0]
        + "\nt:\n\techo '$(SUMMARY)' $(NO_SKIPS)\n"
    )

    def make(summary: str) -> int:
        command = ["make", "-C", str(tmp_path), f"SUMMARY={summary}", "t"]
        return subprocess.run(command, capture_output=True, check=False).returncode

    assert make("9 passed in 1s") == 0
    assert make("8 passed, 1 skipped in 1s") != 0


def test_every_image_has_a_dockerfile_whose_sources_exist():
    for dockerfile in changed.IMAGES.values():
        for source in changed.sources(dockerfile):
            assert (ROOT / source).exists(), f"{dockerfile}: {source}"


def test_an_unknown_base_selects_everything():
    every = changed.changed_files("0" * 40)
    assert changed.components(every) == ALL


class Cluster:
    """Stands in for kubectl, the revision wait and the registry."""

    def __init__(self, monkeypatch, live: bool = True, fail_at: str = ""):
        self.events: list[tuple] = []
        self.fail_at = fail_at
        previous = {name: f"docker.io/microwave1005/{name}:0.1.0"
                    for name in ("credit-scorer", "credit-api")}  # fmt: skip
        monkeypatch.setattr(release, "live_images", lambda: previous if live else {})
        monkeypatch.setattr(release, "built", lambda: {
            "credit-scorer": "docker.io/microwave1005/credit-scorer@sha256:new"
        })  # fmt: skip
        monkeypatch.setattr(release, "scorer_rollout", self.rollout)
        monkeypatch.setattr(release, "apply", lambda images, release_id: self.log(
            "restore", release_id, images["credit-scorer"]))  # fmt: skip
        monkeypatch.setattr(release, "tracking", lambda *args: self.log(*args))
        monkeypatch.setattr(release, "check_errors", lambda: None)
        monkeypatch.setattr(release, "run", lambda *command: "")

    def log(self, *event) -> None:
        self.events.append(event)
        if event[0] == self.fail_at or event[1:2] == (self.fail_at,):
            raise RuntimeError(f"failed at {self.fail_at}")

    def rollout(self, images, release_id, canary=None, challenger=False) -> None:
        self.log("rollout", release_id, images["credit-scorer"].split("/")[-1], canary, challenger)

    def deploy(self, promote: bool = True) -> None:
        release.deploy("b1", promote, canary_seconds=0, sleep=lambda _: None)


def test_release_canaries_the_challenger_then_promotes_then_rolls_out(monkeypatch):
    cluster = Cluster(monkeypatch)
    cluster.deploy()
    assert cluster.events == [
        ("rollout", "b1-canary", "credit-scorer@sha256:new", 10, True),
        ("promote",),
        ("rollout", "b1", "credit-scorer@sha256:new", None, False),
    ]


def test_a_rejected_model_restores_serving_without_touching_the_alias(monkeypatch):
    cluster = Cluster(monkeypatch, fail_at="promote")
    with pytest.raises(RuntimeError):
        cluster.deploy()
    assert [event[0] for event in cluster.events] == ["rollout", "promote", "restore"]
    assert cluster.events[-1][2].endswith("credit-scorer:0.1.0")


def test_a_failed_rollout_after_promotion_rolls_back_the_alias_and_images(monkeypatch):
    cluster = Cluster(monkeypatch, fail_at="b1")
    with pytest.raises(RuntimeError):
        cluster.deploy()
    assert [event[0] for event in cluster.events] == [
        "rollout", "promote", "rollout", "rollback", "restore",
    ]  # fmt: skip


def test_first_release_has_no_canary(monkeypatch):
    cluster = Cluster(monkeypatch, live=False)
    cluster.deploy()
    assert [event[0] for event in cluster.events] == ["promote", "rollout"]


@pytest.mark.parametrize(("canary", "challenger", "model"),
                         [(10, True, "challenger"), (10, False, "champion"), (None, False, "champion")])  # fmt: skip
def test_release_overlay_pins_the_digest_and_renders(tmp_path, canary, challenger, model):
    directory = INFRA / "kubernetes/ml-serving/overlays/.release-test"
    digest = "sha256:" + "a" * 64
    release.overlay(directory, {"credit-scorer": f"docker.io/microwave1005/credit-scorer@{digest}"},
                    "b7", canary, challenger)  # fmt: skip
    try:
        render.cache_clear()
        objects.cache_clear()
        scorer = next(o for o in objects(directory) if o["metadata"]["name"] == "credit-scorer"
                      and o["kind"] == "InferenceService")["spec"]["predictor"]  # fmt: skip
    finally:
        (directory / "kustomization.yaml").unlink()
        directory.rmdir()
    assert scorer["containers"][0]["image"].endswith(f"credit-scorer@{digest}")
    assert scorer.get("canaryTrafficPercent") == canary
    assert scorer["containers"][0]["env"][0]["value"].endswith("@" + model)
    assert scorer["annotations"] == {"credit-platform/release": "b7"}


@pytest.mark.parametrize("published", [False, True])
def test_built_digests_come_from_buildx_metadata(monkeypatch, tmp_path, published):
    monkeypatch.setattr(release, "RESULTS", tmp_path / "images.json")
    commands = []

    def fake(command, **_):
        commands.append(command)
        if "--metadata-file" in command:
            metadata = command[command.index("--metadata-file") + 1]
            (tmp_path / metadata.rsplit("/", 1)[1]).write_text(
                json.dumps({"containerimage.digest": "sha256:abc"})
            )
        return subprocess.CompletedProcess(command, 0 if published else 1)

    monkeypatch.setattr(release.subprocess, "run", fake)
    release.main(["build", "--tag", "c0ffee", "credit-api"])
    reference = "docker.io/microwave1005/credit-api@sha256:abc"
    assert release.built() == {"credit-api": reference}
    assert "docker.io/microwave1005/credit-api:c0ffee" in commands[0]
    create = ["docker", "buildx", "imagetools", "create", "-t",
              "docker.io/microwave1005/credit-api:0.1.0", reference]  # fmt: skip
    assert (create in commands) is not published


def jenkinsfile() -> str:
    return (ROOT / "Jenkinsfile").read_text()


def test_every_make_target_the_pipelines_call_exists():
    targets = set(re.findall(r"^([\w-]+):", (ROOT / "Makefile").read_text(), re.MULTILINE))
    workflow = (ROOT / ".github/workflows/ci.yaml").read_text()
    called = set(re.findall(r"make ([a-z][\w-]*[a-z])\b", jenkinsfile() + workflow))
    assert {f"test-{name}" for name in ALL} <= targets
    assert called - {"test"} <= targets


def test_workflow_matrix_covers_every_suite_and_actions_are_pinned():
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yaml").read_text())
    assert workflow["jobs"]["test"]["strategy"]["matrix"]["component"] == ALL
    uses = [step["uses"] for job in workflow["jobs"].values() for step in job["steps"] if "uses" in step]
    assert all(re.search(r"@v\d+\.\d+\.\d+$", action) for action in uses)


def test_jenkinsfile_gates_the_release_and_never_interpolates_secrets():
    text = jenkinsfile()
    stages = re.findall(r"stage\('([^']+)'\)", text)
    assert stages.index("Scan images") < stages.index("Train") < stages.index("Approval")
    assert stages.index("Approval") < stages.index("Release")
    # Credentials are only expanded by the shell: no Groovy (double-quoted) string holds them.
    groovy_strings = re.findall(r'(?:sh|script:)\s*\(?\s*"([^"]*)"', text)
    for name in ("DOCKER_PASSWORD", "DOCKER_USER", "KUBECONFIG"):
        assert not [command for command in groovy_strings if name in command]
    assert """sh 'echo "$DOCKER_PASSWORD" | docker login""" in text
