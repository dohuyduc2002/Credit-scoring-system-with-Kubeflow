"""Dry run of infra/install.sh against fake kubectl, helm, kustomize, git and go."""

from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import sys

import pytest
import yaml
from platform_repo import INFRA, ROOT, versions

FAKE = r'''#!/usr/bin/env python3
"""Records every call; keeps created Secrets so reruns and reads behave like a cluster."""
import base64, json, os, pathlib, sys

state = pathlib.Path(os.environ["FAKE_STATE"])
tool, args = pathlib.Path(sys.argv[0]).name, sys.argv[1:]
with (state / "calls.jsonl").open("a") as log:
    log.write(json.dumps([tool, *args]) + "\n")
store = state / "secrets.json"
secrets = json.loads(store.read_text()) if store.exists() else {}


def option(flag):
    return args[args.index(flag) + 1] if flag in args else "default"


if tool == "git" and "clone" in args:
    for script in ("pkg/postgressetup", "go/core/pkg/postgressetup"):
        directory = pathlib.Path(args[-1]) / script
        directory.mkdir(parents=True)
        (directory / "setup.sql").write_text("select 1;\n")
elif tool == "kubectl" and args[:2] == ["get", "secret"]:
    key = f"{option('-n')}/{args[2]}"
    if key not in secrets:
        sys.exit(1)
    for arg in args:
        if arg.startswith("jsonpath={.data."):
            value = secrets[key][arg.removeprefix("jsonpath={.data.")[:-1]]
            print(base64.b64encode(value.encode()).decode(), end="")
elif tool == "kubectl" and args[:3] == ["create", "secret", "generic"]:
    data = {}
    for arg in args:
        if arg == "--from-env-file=/dev/stdin":
            data = dict(line.split("=", 1) for line in sys.stdin.read().splitlines() if line)
        elif arg.startswith("--from-file="):
            source = arg.removeprefix("--from-file=")
            if "=" in source:
                name, path = source.split("=", 1)
                data[name] = pathlib.Path(path).read_text()
            else:
                data = {p.name: "binary" for p in pathlib.Path(source).iterdir()}
    secrets[f"{option('-n')}/{args[3]}"] = data
    store.write_text(json.dumps(secrets))
elif tool == "kubectl" and "exec" in args and "-i" in args:
    sys.stdin.read()
'''


def install(tmp_path, *steps: str, **env: str) -> subprocess.CompletedProcess:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    for name in ("kubectl", "helm", "kustomize", "git", "go"):
        fake = bin_dir / name
        fake.write_text(FAKE.replace("/usr/bin/env python3", sys.executable))
        fake.chmod(0o755)
    return subprocess.run(
        ["bash", str(INFRA / "install.sh"), *steps],
        env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}",
             "FAKE_STATE": str(tmp_path), **env},
        capture_output=True, text=True, check=False, timeout=120,
    )  # fmt: skip


def calls(tmp_path) -> list[list[str]]:
    return [json.loads(line) for line in (tmp_path / "calls.jsonl").read_text().splitlines()]


@pytest.fixture(scope="module")
def full_run(tmp_path_factory):
    directory = tmp_path_factory.mktemp("install")
    done = install(directory, "all", DEX_USER_PASSWORD_HASH="not-a-real-hash",
                   LOGSTASH_HOSTS="10.0.0.4:5044")  # fmt: skip
    assert done.returncode == 0, done.stderr
    return directory, done.stdout


def test_steps_run_in_dependency_order(full_run):
    order = [line.removeprefix("== ") for line in full_run[1].splitlines() if line.startswith("== ")]
    assert order == ["namespaces", "keda", "secrets", "kubeflow", "gateway", "monitoring", "storage",
                     "databases", "features", "strimzi", "flink", "streaming", "airflow", "mlflow",
                     "openmetadata", "serving", "llm-gateway", "agents"]  # fmt: skip


def test_the_agent_platform_is_applied_behind_its_gateway(full_run):
    applied = [
        call[-1].removeprefix(f"{INFRA}/")
        for call in calls(full_run[0])
        if call[:3] == ["kubectl", "apply", "-k"]
    ]
    tail = applied[applied.index("kubernetes/kagent-access") :]
    assert tail == ["kubernetes/kagent-access", "kubernetes/agent-gateway", "kubernetes/agents",
                    "kubernetes/agents/worker-pool", "kubernetes/agent-gateway/dashboard"]  # fmt: skip


def test_every_substrate_credential_is_created_before_its_chart(full_run):
    commands = [" ".join(call) for call in calls(full_run[0])]
    created = [c.split()[-1] for c in commands if c.startswith("go run ./cmd/ate-setup create")]
    assert created == ["podcertificate-controller-cas", "jwt-authority-pool", "actor-id-ca-pool",
                       "actor-id-ca-certs", "egress-mitm-ca-pool", "api-authentication-config"]  # fmt: skip
    last = max(i for i, c in enumerate(commands) if "ate-setup create" in c)
    assert last < next(i for i, c in enumerate(commands) if "substrate-podcert" in c)


def test_the_profile_namespace_is_adopted_by_its_profile(full_run):
    """The installer creates it first, to hold the pipelines' secret."""
    profile = yaml.safe_load(
        (INFRA / "kubeflow/manifests/common/user-namespace/base/profile-instance.yaml").read_text()
    )
    namespace, owner = profile["metadata"]["name"], profile["spec"]["owner"]["name"]
    assert ["kubectl", "annotate", "namespace", namespace, f"owner={owner}", "--overwrite"] in calls(full_run[0])


def test_openmetadata_asks_for_no_secret_of_the_airflow_it_does_not_bundle():
    values = yaml.safe_load((INFRA / "helm/openmetadata/values.yaml").read_text())
    client = values["openmetadata"]["config"]["pipelineServiceClientConfig"]
    assert client["enabled"] is False and client["airflow"]["auth"]["enabled"] is False
    assert values["podSecurityContext"]["runAsUser"] == 65532  # the user openmetadata/server runs as


def test_only_gke_nodes_keep_the_cni_path_of_gke(tmp_path):
    patch = INFRA / "kubeflow/manifests/common/istio/istio-install/components/gke-cni/gke-cni-patch.yaml"
    assert "path: /home/kubernetes/bin" in patch.read_text()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for provider, expected in (("gce://project/zone/node", "/home/kubernetes/bin"),
                               ("azure:///subscriptions/x", "/opt/cni/bin")):  # fmt: skip
        applied = tmp_path / "applied.yaml"
        fakes = {
            "kubectl": f'case "$*" in "get nodes"*) echo "{provider}";; "apply --server-side"*) '
            f'cp "${{@: -1}}" "{applied}";; esac',
            "kustomize": 'echo "          path: /home/kubernetes/bin"',
            "git": ":",
        }
        for name, script in fakes.items():
            (bin_dir / name).write_text(f"#!/usr/bin/env bash\n{script}\n")
            (bin_dir / name).chmod(0o755)
        done = subprocess.run(
            ["bash", str(INFRA / "install.sh"), "kubeflow"],
            env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"},
            capture_output=True, text=True, check=False, timeout=60,
        )  # fmt: skip
        assert done.returncode == 0, done.stderr
        assert applied.read_text().split()[-1] == expected


def test_existing_namespaces_keep_their_labels(full_run):
    """The fake cluster has every namespace, so none may be written again."""
    commands = calls(full_run[0])
    assert ["kubectl", "get", "namespace", "kagent"] in commands
    assert not [c for c in commands if c[:3] == ["kubectl", "create", "namespace"]]


def test_the_source_schema_exists_before_the_connector(full_run):
    commands = [" ".join(call).replace(f"{INFRA}/", "") for call in calls(full_run[0])]
    order = [
        commands.index("kubectl apply -f kubernetes/streaming/source-init.yaml"),
        commands.index("kubectl wait --for=condition=complete job/loan-system-init -n data-platform --timeout=10m"),
        commands.index("kubectl apply -k kubernetes/streaming"),
    ]  # fmt: skip
    assert order == sorted(order)


def test_gateway_callers_hold_the_keys_the_gateway_checks(tmp_path):
    assert install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="x").returncode == 0
    secrets = json.loads((tmp_path / "secrets.json").read_text())
    gateway = secrets["agent-gateway/agent-gateway-secrets"]
    assert len(gateway["SESSION_KEY"]) == 64
    for server in ("credit", "insights"):
        token = secrets[f"credit-agents/{server}-mcp-auth"]["token"]
        assert gateway[f"{server.upper()}_MCP_TOKEN"] == token
    for agent in ("coordinator", "review-service", "analytics-agent"):
        key = gateway["AGW_KEY_" + agent.upper().replace("-", "_")]
        assert secrets[f"credit-agents/gateway-key-{agent}"] == {"apiKey": key}
    for agent in ("risk-analyst", "policy-specialist", "monitoring-specialist"):
        key = gateway["AGW_KEY_" + agent.upper().replace("-", "_")]
        assert secrets[f"credit-agents/gateway-key-{agent}"] == {"authorization": f"Bearer {key}"}
    analysts = json.loads(secrets["credit-agents/credit-review-auth"]["REVIEW_ANALYST_TOKENS"])
    assert list(analysts) == ["analyst"] and len(analysts["analyst"]) >= 32
    assert secrets["credit-agents/credit-review-app-db"]["APP_DB_USER"] == "credit_review"


def test_analytics_secrets_agree_with_each_other(tmp_path):
    assert install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="x").returncode == 0
    secrets = json.loads((tmp_path / "secrets.json").read_text())
    gateway = secrets["agent-gateway/agent-gateway-secrets"]
    bifrost = secrets["llm-gateway/bifrost-secrets"]
    for name in ("BIFROST_KEY_REVIEW", "BIFROST_KEY_ANALYTICS"):
        assert bifrost[name].startswith("sk-bf-") and len(bifrost[name]) > 40
        assert gateway[name] == bifrost[name]
    assert bifrost["BIFROST_KEY_REVIEW"] != bifrost["BIFROST_KEY_ANALYTICS"]
    assert gateway["SEMANTIC_MCP_TOKEN"] == secrets["data-platform/semantic-mcp-auth"]["token"]
    assert secrets["credit-agents/metabase-publisher"] == secrets["data-platform/metabase-publisher"]
    database = secrets["credit-agents/credit-analytics-app-db"]
    assert database["APP_DB_USER"] == "analytics"
    assert database["APP_DB_PASSWORD"] == secrets["data-platform/app-db-passwords"]["ANALYTICS_DB_PASSWORD"]
    analysts = json.loads(secrets["credit-agents/credit-analytics-auth"]["ANALYTICS_ANALYST_TOKENS"])
    assert list(analysts) == ["analyst"] and len(analysts["analyst"]) >= 32
    assert "llm-gateway/llm-external" not in secrets


def test_the_external_api_key_is_optional_and_stays_off_command_lines(tmp_path):
    done = install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="x", EXTERNAL_LLM_API_KEY="external-key-value")
    assert done.returncode == 0, done.stderr
    secrets = json.loads((tmp_path / "secrets.json").read_text())
    assert secrets["llm-gateway/llm-external"] == {"EXTERNAL_LLM_API_KEY": "external-key-value"}
    assert "external-key-value" not in json.dumps(calls(tmp_path))


def test_the_llm_gateway_and_analytics_schema_come_before_the_agents(full_run):
    commands = [" ".join(call).replace(f"{INFRA}/", "") for call in calls(full_run[0])]
    grant = next(i for i, c in enumerate(commands) if "GRANT credit_analytics TO analytics" in c)
    order = [
        commands.index("kubectl apply -k kubernetes/llm-gateway"),
        grant,
        commands.index("kubectl apply -k kubernetes/agent-gateway"),
        commands.index("kubectl apply -k kubernetes/agents"),
    ]
    assert order == sorted(order)


def test_charts_are_installed_at_the_pinned_versions(full_run):
    releases = {
        call[3]: call[call.index("--version") + 1]
        for call in calls(full_run[0])
        if call[:3] == ["helm", "upgrade", "--install"]
    }
    pins = {k: v for group in versions().values() if isinstance(group, dict) for k, v in group.items()}
    assert releases["airflow"] == pins["airflow_helm_chart"]
    assert releases["mlflow"] == pins["mlflow_helm_chart"]
    assert releases["kube-prometheus-stack"] == pins["kube_prometheus_stack"]
    assert releases["seaweedfs"] == pins["seaweedfs"] + ".0"
    assert releases["kagent"] == pins["kagent"] and releases["substrate"] == pins["substrate"]
    assert releases["strimzi"] == pins["strimzi"] and releases["keda"] == pins["keda"]
    assert releases["flink-kubernetes-operator"] == pins["flink_operator"]


def test_secrets_cover_what_workloads_reference_and_stay_off_command_lines(full_run):
    secrets = json.loads((full_run[0] / "secrets.json").read_text())
    assert {
        "data-platform/clickhouse-credentials", "data-platform/app-db-credentials",
        "data-platform/clickhouse-reader-credentials",
        "credit-serving/app-db-credentials", "credit-agents/credit-agents-app-db",
        "credit-agents/credit-mcp-auth", "credit-agents/insights-mcp-auth",
        "data-platform/metabase-admin", "mlflow/lake-credentials",
        "kafka/source-db-credentials", "data-platform/feast-db-credentials",
        "data-platform/feast-redis-credentials", "flink/source-db-credentials",
        "kubeflow-user-example-com/lake-credentials",
    } <= set(secrets)  # fmt: skip
    assert {"llm-gateway/bifrost-secrets", "credit-agents/metabase-publisher"} <= set(secrets)
    command_lines = "\n".join(" ".join(call) for call in calls(full_run[0]))
    generated = [
        value
        for data in secrets.values()
        for key, value in data.items()
        if any(word in key.upper() for word in ("PASSWORD", "SECRET", "TOKEN")) and len(value) > 8
    ]
    assert len(generated) > 15
    assert [value for value in generated if value in command_lines] == []


def test_a_second_run_keeps_existing_secrets(tmp_path):
    assert install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="x").returncode == 0
    first = (tmp_path / "secrets.json").read_text()
    (tmp_path / "calls.jsonl").unlink()
    again = install(tmp_path, "secrets")
    assert again.returncode == 0, again.stderr
    assert (tmp_path / "secrets.json").read_text() == first
    assert not [c for c in calls(tmp_path) if c[1:4] == ["create", "secret", "generic"]]


def test_the_redis_url_carries_the_generated_password(tmp_path):
    assert install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="x").returncode == 0
    redis = json.loads((tmp_path / "secrets.json").read_text())["data-platform/feast-redis-credentials"]
    password = redis["REDIS_PASSWORD"]
    assert "," not in password and len(password) >= 32
    assert redis["FEAST_REDIS_URL"] == f"redis://:{password}@feast-redis.data-platform:6379/0"


def test_missing_dex_password_and_unknown_steps_are_refused(tmp_path):
    missing = install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="")
    assert missing.returncode != 0 and "DEX_USER_PASSWORD_HASH" in missing.stderr
    unknown = install(tmp_path, "warehouse")
    assert unknown.returncode == 2 and "unknown step" in unknown.stderr


def test_base64_reads_round_trip(tmp_path):
    """The app database password copied to credit-serving is the generated one."""
    assert install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="x").returncode == 0
    secrets = json.loads((tmp_path / "secrets.json").read_text())
    source = secrets["data-platform/app-db-credentials"]["APP_DB_PASSWORD"]
    assert secrets["credit-serving/app-db-credentials"]["APP_DB_PASSWORD"] == source
    assert base64.b64encode(source.encode()).decode() not in json.dumps(calls(tmp_path))


def environment_variables_read_by_airflow_tasks() -> set[str]:
    """Variables without which a DAG task fails: hard lookups and workflow placeholders."""
    packages = ("data_platform/ingestion", "data_platform/metadata", "data_platform/bi", "ai_platform/features")
    names: set[str] = set()
    for package in packages:
        for path in (ROOT / package).rglob("*"):
            if ".venv" in path.parts or path.suffix not in {".py", ".yaml"}:
                continue
            text = path.read_text()
            names.update(re.findall(r"""(?:environ|env)\["([A-Z][A-Z0-9_]+)"\]""", text))
            if path.suffix == ".yaml":
                names.update(re.findall(r"\$\{([A-Z][A-Z0-9_]+)\}", text))
    ingestion = ROOT / "data_platform/orchestration/airflow/dags/openmetadata_ingestion.py"
    names.update(re.findall(r'"([A-Z_]+_(?:SERVERS|URL))",', ingestion.read_text()))
    return names - {"DBT_ARTIFACTS_DIR"}  # set by the task that runs dbt


def test_airflow_values_supply_every_variable_the_tasks_read(tmp_path):
    assert install(tmp_path, "secrets", DEX_USER_PASSWORD_HASH="x").returncode == 0
    secrets = json.loads((tmp_path / "secrets.json").read_text())
    values = yaml.safe_load((ROOT / "infra/helm/airflow/values.yaml").read_text())
    platform = yaml.safe_load((ROOT / "infra/kubernetes/data-platform/kustomization.yaml").read_text())
    env = next(g for g in platform["configMapGenerator"] if g["name"] == "platform-env")
    supplied = {literal.split("=", 1)[0] for literal in env["literals"]}
    for source in yaml.safe_load(values["extraEnvFrom"]):
        if "secretRef" in source:
            supplied.update(secrets[f"data-platform/{source['secretRef']['name']}"])
    supplied.update(entry["name"] for entry in yaml.safe_load(values["extraEnv"]))
    required = environment_variables_read_by_airflow_tasks()
    assert {"CLICKHOUSE_HOST", "FEAST_REDIS_URL", "KAFKA_CONNECT_URL", "METABASE_URL"} <= required
    assert required <= supplied, sorted(required - supplied)
