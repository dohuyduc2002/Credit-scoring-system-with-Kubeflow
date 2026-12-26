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
        (["ai_platform/serving/transformer.py"], ["ml", "agents", "integration", "infra"],
         ["credit-scorer", "credit-airflow"]),
        (["ai_platform/features/online.py"],
         ["orchestration", "ml", "features", "agents", "integration", "infra"],
         ["credit-scorer", "credit-agents", "credit-features", "credit-airflow"]),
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
        previous = {name: "docker.io/microwave1005/credit-scorer:0.1.0"
                    for name in ("credit-scorer", "credit-scorer-transformer")}  # fmt: skip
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
        model, transformer = (images[n].split("/")[-1] for n in release.COMPONENT_IMAGES.values())
        self.log("rollout", release_id, model, transformer, canary, challenger)

    def deploy(self, promote: bool = True) -> None:
        release.deploy("b1", promote, canary_seconds=0, sleep=lambda _: None)


def test_release_canaries_the_challenger_then_promotes_then_rolls_out(monkeypatch):
    cluster = Cluster(monkeypatch)
    cluster.deploy()
    new, old = "credit-scorer@sha256:new", "credit-scorer:0.1.0"
    # The transformer keeps its image while the new model server is the canary.
    assert cluster.events == [
        ("rollout", "b1-canary", new, old, 10, True),
        ("promote",),
        ("rollout", "b1", new, new, None, False),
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
def test_release_overlay_pins_the_digests_and_renders(tmp_path, canary, challenger, model):
    directory = INFRA / "kubernetes/ml-serving/overlays/.release-test"
    digests = {"credit-scorer": "sha256:" + "a" * 64, "credit-scorer-transformer": "sha256:" + "b" * 64}
    images = {name: f"docker.io/microwave1005/credit-scorer@{d}" for name, d in digests.items()}
    release.overlay(directory, images, "b7", canary, challenger)
    try:
        render.cache_clear()
        objects.cache_clear()
        spec = next(o for o in objects(directory) if o["metadata"]["name"] == "credit-scorer"
                    and o["kind"] == "InferenceService")["spec"]  # fmt: skip
    finally:
        (directory / "kustomization.yaml").unlink()
        directory.rmdir()
    predictor, transformer = spec["predictor"], spec["transformer"]
    assert predictor["containers"][0]["image"] == images["credit-scorer"]
    assert transformer["containers"][0]["image"] == images["credit-scorer-transformer"]
    assert predictor.get("canaryTrafficPercent") == canary and "canaryTrafficPercent" not in transformer
    assert predictor["containers"][0]["env"][0]["value"].endswith("@" + model)
    assert predictor["annotations"] == transformer["annotations"] == {"credit-platform/release": "b7"}


def test_live_images_are_read_from_both_components(monkeypatch):
    spec = {name: {"containers": [{"image": f"r/{name}:1"}]} for name in release.COMPONENT_IMAGES}
    monkeypatch.setattr(release, "get", lambda *_: {"spec": spec})
    assert release.live_images() == {
        "credit-scorer": "r/predictor:1",
        "credit-scorer-transformer": "r/transformer:1",
    }


def test_a_rollout_waits_until_both_components_have_a_new_ready_revision(monkeypatch):
    def revisions(created: str, ready: str) -> dict:
        return {"latestCreatedRevision": created, "latestReadyRevision": ready}

    old = {"predictor": revisions("p1", "p1"), "transformer": revisions("t1", "t1")}
    seen = [
        old,  # before the apply
        old,  # the controller has not caught up
        {"predictor": revisions("p2", "p2"), "transformer": revisions("t2", "t1")},
        {"predictor": revisions("p2", "p2"), "transformer": revisions("t2", "t2")},
    ]
    monkeypatch.setattr(release, "component_status", lambda: seen.pop(0))
    monkeypatch.setattr(release, "apply", lambda *_, **__: None)
    monkeypatch.setattr(release.time, "sleep", lambda _: None)
    release.scorer_rollout({}, "b2")
    assert seen == []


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
    release.main(["build", "--tag", "c0ffee", "credit-scorer"])
    reference = "docker.io/microwave1005/credit-scorer@sha256:abc"
    assert release.built() == {"credit-scorer": reference}
    assert "docker.io/microwave1005/credit-scorer:c0ffee" in commands[0]
    create = ["docker", "buildx", "imagetools", "create", "-t",
              "docker.io/microwave1005/credit-scorer:0.1.0", reference]  # fmt: skip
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
