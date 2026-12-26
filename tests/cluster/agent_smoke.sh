#!/usr/bin/env bash
# One real kagent turn on a throwaway kind cluster, installed with infra/install.sh:
# coordinator -> policy specialist (in Substrate's gVisor sandbox) -> agentgateway -> MCP server ->
# PostgreSQL, with a scripted model behind Bifrost. No language model is called.
#   tests/cluster/agent_smoke.sh            KEEP=1 leaves the cluster and prints its kubeconfig
# Needs docker, kind, kubectl, helm, kustomize, go, openssl, git and a Linux host with cgroup v2.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HERE="$ROOT/tests/cluster"
CLUSTER=credit-smoke
AGENTS_IMAGE=docker.io/microwave1005/credit-agents:0.1.0

version() {
  awk -v key="$1:" '$1 == key { gsub(/"/, "", $2); print $2; found = 1; exit }
    END { exit !found }' "$ROOT/versions.yaml"
}
say() { echo "==> $*"; }

[ "$(stat -fc %T /sys/fs/cgroup)" = cgroup2fs ] || {
  echo "the agent sandbox needs cgroup v2" >&2
  exit 1
}

# Its own kubeconfig: the installer acts on the current context, which must be this cluster only.
KUBECONFIG=$(mktemp)
export KUBECONFIG

diagnose() {
  set +e
  say "pods"
  kubectl get pods -A -o wide
  say "warnings"
  kubectl get events -A --field-selector type=Warning --sort-by=.lastTimestamp | tail -30
  say "kagent resources"
  kubectl get agents.api.kagent.dev,harnesses.api.kagent.dev,remotemcpservers.api.kagent.dev \
    -n credit-agents -o yaml | tail -120
  for target in credit-serving/smoke-model kagent/kagent-controller kagent/kagent-default \
    agent-gateway/agent-gateway llm-gateway/bifrost ate-system/ate-controller ate-system/ate-api-server \
    ate-system/atenet-router ate-system/atenet-egress credit-agents/credit-mcp; do
    say "logs $target"
    kubectl logs -n "${target%/*}" "deployment/${target#*/}" --all-containers --tail=60 | cut -c1-600
  done
  say "logs atelet"
  kubectl logs -n ate-system daemonset/atelet --tail=60 | cut -c1-600
}

finish() {
  local status=$?
  [ "$status" = 0 ] || diagnose
  if [ -n "${KEEP:-}" ]; then
    say "cluster kept: KUBECONFIG=$KUBECONFIG"
  else
    kind delete cluster --name "$CLUSTER"
    rm -f "$KUBECONFIG"
  fi
}

say "create the cluster"
kind create cluster --name "$CLUSTER" --config "$HERE/kind.yaml" \
  --image "kindest/node:v$(version kind_node)" --wait 5m
trap finish EXIT
kubectl apply -f "$HERE/small-node.yaml"

say "build and load the agents image"
docker build -q -f "$ROOT/ai_platform/agents/Dockerfile" -t "$AGENTS_IMAGE" "$ROOT"
kind load docker-image --name "$CLUSTER" "$AGENTS_IMAGE"

# Only the monitoring CRDs: the charts and overlays declare ServiceMonitors.
for kind in servicemonitors podmonitors prometheusrules; do
  kubectl apply --server-side -f "https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/v$(version prometheus_operator_crds)/example/prometheus-operator-crd/monitoring.coreos.com_$kind.yaml"
done

say "install the platform parts the agents need"
DEX_USER_PASSWORD_HASH=unused-in-this-test "$ROOT/infra/install.sh" \
  namespaces keda secrets storage databases llm-gateway

kubectl create configmap smoke-model -n credit-serving --from-file="$HERE/model.py"
kubectl apply -f "$HERE/model.yaml"
kubectl rollout status deployment/smoke-model -n credit-serving --timeout=5m

"$ROOT/infra/install.sh" agents

say "wait for the policies, the tools and the agent"
kubectl wait --for=condition=complete job/smoke-policy-ingest -n data-platform --timeout=10m
kubectl rollout status deployment/credit-mcp -n credit-agents --timeout=10m
kubectl rollout status deployment/credit-review-api -n credit-agents --timeout=10m
kubectl wait --for=condition=Ready agents.api.kagent.dev/credit-coordinator -n credit-agents --timeout=15m

say "ask the coordinator"
report=$(kubectl exec -i -n credit-agents deployment/credit-review-api -- python - <"$HERE/ask.py" | tail -1)
echo "$report"
say "model requests"
kubectl logs -n credit-serving deployment/smoke-model | grep '^{'

chunk=$(python3 -c 'import json, sys
report = json.loads(sys.argv[1])
assert report["status"] == "answered", report
print(report["citations"][0]["chunk_id"])' "$report")
found=$(kubectl exec -i -n data-platform statefulset/app-postgres -- \
  psql -U credit -d credit -Atv chunk="$chunk" <<<"select count(*) from rag.document_chunks where chunk_id = :'chunk'")
[ "$found" = 1 ] || { echo "the cited passage $chunk is not in the policy store" >&2; exit 1; }
say "agent turn verified: the report cites $chunk"
