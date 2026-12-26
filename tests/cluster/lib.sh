# shellcheck shell=bash
# Shared by the cluster smoke tests: a throwaway kind cluster, diagnostics and cleanup.
# Source it, set CLUSTER, then call new_cluster.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HERE="$ROOT/tests/cluster"

version() {
  awk -v key="$1:" '$1 == key { gsub(/"/, "", $2); print $2; found = 1; exit }
    END { exit !found }' "$ROOT/versions.yaml"
}
say() { echo "==> $*"; }

# The state of the cluster, and the logs of every pod that is not ready.
diagnose() {
  set +e
  say "pods"
  kubectl get pods -A -o wide
  say "warnings"
  kubectl get events -A --field-selector type=Warning --sort-by=.lastTimestamp | tail -40
  kubectl get pods -A --no-headers |
    awk '$4 != "Completed" { split($3, r, "/"); if ($4 != "Running" || r[1] != r[2]) print $1, $2 }' |
    head -12 | while read -r namespace pod; do
    say "not ready: $namespace/$pod"
    kubectl describe pod -n "$namespace" "$pod" | tail -15 | cut -c1-600
    kubectl logs -n "$namespace" "$pod" --all-containers --tail=40 | cut -c1-600
    kubectl logs -n "$namespace" "$pod" --all-containers --previous --tail=20 2>/dev/null | cut -c1-600
  done
}

finish() {
  local status=$?
  if [ "$status" != 0 ]; then
    diagnose
    ${EXTRA_DIAGNOSTICS:-true}
  fi
  if [ -n "${KEEP:-}" ]; then
    say "cluster kept: KUBECONFIG=$KUBECONFIG"
  else
    kind delete cluster --name "$CLUSTER"
    rm -f "$KUBECONFIG"
  fi
}

new_cluster() {
  [ "$(stat -fc %T /sys/fs/cgroup)" = cgroup2fs ] || {
    echo "the cluster tests need cgroup v2" >&2
    exit 1
  }
  # Its own kubeconfig: the installer acts on the current context, which must be this cluster only.
  KUBECONFIG=$(mktemp)
  export KUBECONFIG
  say "create the cluster"
  kind create cluster --name "$CLUSTER" --config "$HERE/kind.yaml" \
    --image "kindest/node:v$(version kind_node)" --wait 5m
  trap finish EXIT
  kubectl apply -f "$HERE/small-node.yaml"
}

# The monitoring CRDs alone, for steps whose manifests declare ServiceMonitors.
monitoring_crds() {
  local kind release
  release="https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/v$(version prometheus_operator_crds)"
  for kind in servicemonitors podmonitors prometheusrules; do
    # kubectl gives up on the first 503 of the file host; curl tries again.
    curl -fsSL --retry 5 --retry-all-errors \
      "$release/example/prometheus-operator-crd/monitoring.coreos.com_$kind.yaml" |
      kubectl apply --server-side -f -
  done
}

# ready <namespace>...: every workload there finishes rolling out.
ready() {
  local namespace workload
  for namespace in "$@"; do
    for workload in $(kubectl get deployments,statefulsets,daemonsets -n "$namespace" -o name); do
      kubectl rollout status "$workload" -n "$namespace" --timeout=10m
    done
  done
}
