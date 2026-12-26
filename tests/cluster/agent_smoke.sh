#!/usr/bin/env bash
# One real kagent turn on a throwaway kind cluster, installed with infra/install.sh:
# coordinator -> policy specialist (in Substrate's gVisor sandbox) -> agentgateway -> MCP server ->
# PostgreSQL, with a scripted model behind Bifrost. No language model is called.
#   tests/cluster/agent_smoke.sh            KEEP=1 leaves the cluster and prints its kubeconfig
# Needs docker, kind, kubectl, helm, kustomize, go, openssl, git and a Linux host with cgroup v2.
set -euo pipefail

# shellcheck source=tests/cluster/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
CLUSTER=credit-smoke
AGENTS_IMAGE=docker.io/microwave1005/credit-agents:0.1.0

diagnose_agents() {
  say "kagent resources"
  kubectl get agents.api.kagent.dev,harnesses.api.kagent.dev,remotemcpservers.api.kagent.dev \
    -n credit-agents -o yaml | tail -120
  for target in credit-serving/deployment/smoke-model kagent/deployment/kagent-controller \
    kagent/deployment/kagent-default agent-gateway/deployment/agent-gateway \
    llm-gateway/deployment/bifrost ate-system/deployment/ate-controller \
    ate-system/deployment/ate-api-server ate-system/deployment/atenet-egress \
    ate-system/daemonset/atelet; do
    say "logs $target"
    kubectl logs -n "${target%%/*}" "${target#*/}" --all-containers --tail=60 | cut -c1-600
  done
}
EXTRA_DIAGNOSTICS=diagnose_agents

new_cluster

say "build and load the agents image"
docker build -q -f "$ROOT/ai_platform/agents/Dockerfile" -t "$AGENTS_IMAGE" "$ROOT"
kind load docker-image --name "$CLUSTER" "$AGENTS_IMAGE"

monitoring_crds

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
requests=$(kubectl logs -n credit-serving deployment/smoke-model | grep '^{')
echo "$requests"
python3 -c 'import json, sys
offered = {name for line in sys.argv[1].splitlines() for name in json.loads(line)["tools"]}
unwanted = offered & {"bash", "list_files", "grep_file", "ask_user"}
assert not unwanted, f"the agents were offered {sorted(unwanted)}"
assert "knowledge_search" in offered, offered' "$requests"

chunk=$(python3 -c 'import json, sys
report = json.loads(sys.argv[1])
assert report["status"] == "answered", report
print(report["citations"][0]["chunk_id"])' "$report")
found=$(kubectl exec -i -n data-platform statefulset/app-postgres -- \
  psql -U credit -d credit -Atv chunk="$chunk" <<<"select count(*) from rag.document_chunks where chunk_id = :'chunk'")
[ "$found" = 1 ] || { echo "the cited passage $chunk is not in the policy store" >&2; exit 1; }
say "agent turn verified: the report cites $chunk"
