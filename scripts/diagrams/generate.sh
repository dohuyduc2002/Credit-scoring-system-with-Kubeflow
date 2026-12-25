#!/usr/bin/env bash
# Regenerate every image in docs/architecture/diagrams from the repository's manifests.
# Needs kustomize, Graphviz (dot) and KubeDiagrams on PATH:
#   pip install "KubeDiagrams==<platform.kubediagrams in versions.yaml>"
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
for tool in kustomize dot kube-diagrams; do
  command -v "$tool" >/dev/null || { echo "$tool is not on PATH" >&2; exit 1; }
done
python=$(sed -n '1s/^#! *//p' "$(command -v kube-diagrams)")

out=docs/architecture/diagrams
config=scripts/diagrams
rendered=$(mktemp -d)
trap 'rm -rf "$rendered"' EXIT

for component in agents agents/worker-pool agent-gateway llm-gateway streaming feast ml-serving data-platform gateway \
  observability; do
  kustomize build "infra/kubernetes/$component" >"$rendered/${component##*/}.yaml"
done

# $python is unquoted: the shebang may be "/usr/bin/env python3".
render() { $python "$config/render.py" "$@"; }

render "$out/platform_architecture" "$config/platform_architecture.kd" /dev/null
render "$out/data_ml_architecture" "$config/data_ml_architecture.kd" /dev/null
render "$out/agent_architecture" "$config/agent_architecture.kd" /dev/null
render "$out/streaming_architecture" "$config/streaming_architecture.kd" /dev/null
render "$out/k8s_agents" "$config/detail.kdc" --show-kind "$rendered/agents.yaml" "$rendered/worker-pool.yaml"
render "$out/k8s_agent_gateway" "$config/detail.kdc" --show-kind \
  "$rendered/agent-gateway.yaml" "$rendered/llm-gateway.yaml"
render "$out/k8s_streaming" "$config/detail.kdc" "$rendered/streaming.yaml" --show-kind
render "$out/k8s_feast" "$config/detail.kdc" "$rendered/feast.yaml" --show-kind
render "$out/k8s_ml_serving" "$config/detail.kdc" "$rendered/ml-serving.yaml" --show-kind
render "$out/k8s_gateway" "$config/detail.kdc" "$rendered/gateway.yaml" --show-kind
render "$out/k8s_data_observability" "$config/detail.kdc" --show-kind \
  "$rendered/data-platform.yaml" "$rendered/observability.yaml"
