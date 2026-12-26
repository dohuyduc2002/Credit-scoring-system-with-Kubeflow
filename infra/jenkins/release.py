"""Image builds, the training run and the model-serving rollout behind the Jenkinsfile.

python infra/jenkins/release.py build --tag SHA credit-scorer ...
python infra/jenkins/release.py train --snapshot-uri s3://...
python infra/jenkins/release.py deploy --release-id ID [--promote] [--snapshot-uri s3://...]

Credentials reach tools through the environment, files or stdin, never through arguments.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import shutil
import socket
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote

from changed import IMAGES, ROOT

REGISTRY = "docker.io/microwave1005"
MANIFEST_TAG = "0.1.0"  # the tag our manifests deploy
RESULTS = ROOT / ".ci/images.json"
SERVING = ROOT / "infra/kubernetes/ml-serving"
NAMESPACE = "credit-serving"
# The InferenceService's components. Both run the credit-scorer image, but each is released on its
# own: the transformer keeps its image until the new model server has passed the canary.
SCORER = "credit-scorer"
TRANSFORMER = "credit-scorer-transformer"
COMPONENT_IMAGES = {"predictor": SCORER, "transformer": TRANSFORMER}
PROFILE = "kubeflow-user-example-com"
PROMETHEUS = "/api/v1/namespaces/monitoring/services/kube-prometheus-stack-prometheus:9090/proxy"
ERROR_RATIO = (
    'sum(rate(credit_scorer_requests_total{status=~"5.."}[5m]))'
    " / sum(rate(credit_scorer_requests_total[5m]))"
)
MAX_ERROR_RATIO = 0.05


def run(*command: str) -> str:
    """Run a command, failing on a non-zero exit, and return its standard output."""
    return subprocess.run(command, cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE).stdout


def built() -> dict[str, str]:
    """Image name -> ``repository@sha256:...`` for everything this pipeline run built."""
    return json.loads(RESULTS.read_text()) if RESULTS.exists() else {}


def publish_manifest_tag(repository: str, reference: str) -> None:
    """Give the tag the manifests name to the first build of it; an existing tag never moves."""
    tagged = f"{repository}:{MANIFEST_TAG}"
    inspect = ["docker", "buildx", "imagetools", "inspect", tagged]
    if subprocess.run(inspect, capture_output=True, check=False).returncode:
        subprocess.run(["docker", "buildx", "imagetools", "create", "-t", tagged, reference], check=True)


def build(names: list[str], tag: str) -> None:
    RESULTS.parent.mkdir(exist_ok=True)
    references = built()
    for name in names:
        repository = f"{REGISTRY}/{name}"
        metadata = RESULTS.parent / f"{name}.json"
        subprocess.run(
            ["docker", "buildx", "build", "--push", "--build-arg", f"GIT_SHA={tag}",
             "--metadata-file", str(metadata), "-t", f"{repository}:{tag}",
             "-f", IMAGES[name], "."],
            cwd=ROOT,
            check=True,
        )  # fmt: skip
        digest = json.loads(metadata.read_text())["containerimage.digest"]
        references[name] = f"{repository}@{digest}"
        publish_manifest_tag(repository, references[name])
        RESULTS.write_text(json.dumps(references, indent=2))


@contextmanager
def port_forward(namespace: str, service: str, port: int) -> Iterator[str]:
    process = subprocess.Popen(
        ["kubectl", "port-forward", "-n", namespace, f"svc/{service}", f"{port}:{port}"],
        stdout=subprocess.DEVNULL,
    )
    try:
        for _ in range(60):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=1).close()
                break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError(f"cannot reach {namespace}/{service}:{port}")
        yield f"http://127.0.0.1:{port}"
    finally:
        process.terminate()
        process.wait(timeout=30)


def ml(module: str, *args: str, env: dict[str, str] | None = None) -> None:
    subprocess.run(
        ["uv", "run", "--frozen", "--project", "ai_platform/ml", "python", "-m",
         f"ai_platform.ml.{module}", *args],
        cwd=ROOT,
        check=True,
        env={**os.environ, "PYTHONPATH": str(ROOT), **(env or {})},
    )  # fmt: skip


def train(snapshot_uri: str, timeout: int) -> None:
    """Compile with this run's ML image, submit to Kubeflow Pipelines and wait."""
    env = {"CREDIT_ML_IMAGE": built()["credit-ml"]} if "credit-ml" in built() else {}
    ml("pipelines.compile", env=env)
    with tempfile.TemporaryDirectory() as directory:
        token = Path(directory) / "token"
        token.touch(mode=0o600)
        token.write_text(
            run("kubectl", "create", "token", "kfp-ci", "-n", PROFILE,
                "--audience=pipelines.kubeflow.org", "--duration=3h")
        )  # fmt: skip
        env["KF_PIPELINES_SA_TOKEN_PATH"] = str(token)
        with port_forward("kubeflow", "ml-pipeline", 8888) as host:
            # The tracking URI is the one the pipeline pods use, not this machine's.
            ml("pipelines.submit", "run", "--snapshot-uri", snapshot_uri, "--host", host,
               "--mlflow-tracking-uri", "http://mlflow.mlflow:5000",
               "--wait", str(timeout), env=env)  # fmt: skip


def tracking(*args: str) -> None:
    """Run ``ai_platform.ml.tracking`` against the cluster's MLflow and object store."""
    secret = json.loads(
        run("kubectl", "get", "secret", "lake-credentials", "-n", "mlflow", "-o", "json")
    )
    env = {key: base64.b64decode(value).decode() for key, value in secret["data"].items()}
    with (
        port_forward("mlflow", "mlflow", 5000) as mlflow,
        port_forward("data-platform", "seaweedfs-all-in-one", 8333) as lake,
    ):
        env |= {"MLFLOW_TRACKING_URI": mlflow, "S3_ENDPOINT_URL": lake}
        ml("tracking", *args, env=env)


def get(*resource: str) -> dict:
    output = run("kubectl", "get", *resource, "-n", NAMESPACE, "--ignore-not-found", "-o", "json")
    return json.loads(output) if output.strip() else {}


def live_images() -> dict[str, str]:
    found = {}
    if scorer := get("inferenceservice", "credit-scorer"):
        for component, name in COMPONENT_IMAGES.items():
            if spec := scorer["spec"].get(component):
                found[name] = spec["containers"][0]["image"]
    return found


def image_override(name: str, reference: str) -> dict[str, str]:
    """A kustomize ``images`` entry pinning ``name`` to a digest or tag reference."""
    entry = {"name": f"{REGISTRY}/{name}"}
    if "@" in reference:
        return {**entry, "digest": reference.split("@")[1]}
    return {**entry, "newTag": reference.rsplit(":", 1)[1]}


def overlay(
    directory: Path,
    images: dict[str, str],
    release_id: str,
    canary: int | None = None,
    challenger: bool = False,
) -> None:
    """Write a kustomization on top of the base, or of the canary overlay for a challenger."""
    patch: list[dict] = []
    for component, name in COMPONENT_IMAGES.items():
        # A new annotation makes a new Knative revision, which reloads the champion model.
        patch.append({"op": "add", "path": f"/spec/{component}/annotations",
                      "value": {"credit-platform/release": release_id}})  # fmt: skip
        # Patched, not a kustomize image entry: that would give both components the same image.
        if name in images:
            path = f"/spec/{component}/containers/0/image"
            patch.append({"op": "replace", "path": path, "value": images[name]})
    if canary is not None:
        patch.append({"op": "add", "path": "/spec/predictor/canaryTrafficPercent", "value": canary})
    parent = SERVING / ("overlays/canary" if challenger else "base")
    kustomization = {
        "apiVersion": "kustomize.config.k8s.io/v1beta1",
        "kind": "Kustomization",
        "resources": [os.path.relpath(parent, directory)],
        "images": [
            image_override(name, reference)
            for name, reference in images.items()
            if name not in COMPONENT_IMAGES.values()
        ],
        "patches": [
            {
                "target": {"kind": "InferenceService", "name": "credit-scorer"},
                "patch": json.dumps(patch),
            }
        ],
    }
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "kustomization.yaml").write_text(json.dumps(kustomization, indent=2))


def apply(images: dict[str, str], release_id: str, **options: object) -> None:
    directory = SERVING / "overlays/.release"
    overlay(directory, images, release_id, **options)
    try:
        run("kubectl", "apply", "-k", str(directory))
    finally:
        shutil.rmtree(directory)


def component_status() -> dict:
    return get("inferenceservice", "credit-scorer").get("status", {}).get("components", {})


def scorer_rollout(
    images: dict[str, str], release_id: str, timeout: int = 900, **options: object
) -> None:
    """Apply and block until both components have a revision newer than the current one ready."""
    before = component_status()
    previous = {c: before.get(c, {}).get("latestCreatedRevision") for c in COMPONENT_IMAGES}
    apply(images, release_id, **options)
    deadline = time.monotonic() + timeout

    def rolled(component: str, status: dict) -> bool:
        created = status.get("latestCreatedRevision")
        new = created and created != previous[component]
        return bool(new) and created == status.get("latestReadyRevision")

    while time.monotonic() < deadline:
        status = component_status()
        if all(rolled(c, status.get(c, {})) for c in COMPONENT_IMAGES):
            return
        time.sleep(10)
    raise RuntimeError("the new credit-scorer revisions did not become ready")


def check_errors() -> None:
    """Fail if the scorer is answering with server errors; no traffic passes."""
    query = f"{PROMETHEUS}/api/v1/query?query={quote(ERROR_RATIO)}"
    result = json.loads(run("kubectl", "get", "--raw", query))["data"]["result"]
    ratio = float(result[0]["value"][1]) if result else 0.0
    if ratio > MAX_ERROR_RATIO:  # NaN (no requests) compares false
        raise RuntimeError(f"scorer error ratio {ratio:.1%} exceeds {MAX_ERROR_RATIO:.0%}")


def deploy(
    release_id: str,
    promote: bool,
    snapshot_uri: str = "",
    canary_percent: int = 10,
    canary_seconds: int = 600,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Canary, promotion gate, full rollout; undo all of it if any step fails."""
    previous = live_images()
    image = built().get(SCORER)
    fresh = {name: image for name in COMPONENT_IMAGES.values()} if image else {}
    target = {**previous, **fresh}
    promoted = False
    try:
        if SCORER in previous:
            # The transformer stays on its current image until the model side has passed.
            kept = {name: ref for name, ref in previous.items() if name == TRANSFORMER}
            scorer_rollout(
                {**target, **kept},
                f"{release_id}-canary",
                canary=canary_percent,
                challenger=promote,
            )
            sleep(canary_seconds)
            check_errors()
        if promote:
            tracking("promote", *(["--snapshot-uri", snapshot_uri] if snapshot_uri else []))
            promoted = True
        scorer_rollout(target, release_id)
        check_errors()
    except Exception:
        if promoted:
            tracking("rollback")
        if previous:
            apply(previous, f"{release_id}-rollback")
            print(f"rolled back to {previous}")
        raise


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    builder = commands.add_parser("build")
    builder.add_argument("--tag", required=True)
    builder.add_argument("images", nargs="+", choices=list(IMAGES))
    trainer = commands.add_parser("train")
    trainer.add_argument("--snapshot-uri", required=True)
    trainer.add_argument("--timeout", type=int, default=7200)
    deployer = commands.add_parser("deploy")
    deployer.add_argument("--release-id", required=True)
    deployer.add_argument("--promote", action="store_true")
    deployer.add_argument("--snapshot-uri", default="")
    deployer.add_argument("--canary-percent", type=int, default=10)
    deployer.add_argument("--canary-seconds", type=int, default=600)
    args = vars(parser.parse_args(argv))
    command = args.pop("command")
    if command == "build":
        build(args["images"], args["tag"])
    elif command == "train":
        train(**args)
    else:
        deploy(**args)


if __name__ == "__main__":
    main()
