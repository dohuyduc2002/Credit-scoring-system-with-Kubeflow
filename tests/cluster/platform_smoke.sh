#!/usr/bin/env bash
# Install one part of the platform with infra/install.sh on a throwaway kind cluster and wait until
# every workload is ready.
#   tests/cluster/platform_smoke.sh kubeflow|monitoring|openmetadata
# Needs what agent_smoke.sh needs, and htpasswd.
set -euo pipefail

# shellcheck source=tests/cluster/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
part=${1:?kubeflow, monitoring or openmetadata}
CLUSTER="credit-$part"

# Kubeflow's sign-in needs a bcrypt hash; nobody signs in here.
DEX_USER_PASSWORD_HASH=$(htpasswd -bnBC 10 "" "$(openssl rand -hex 16)" | tr -d ':\n')
export DEX_USER_PASSWORD_HASH

new_cluster
case $part in
  kubeflow)
    "$ROOT/infra/install.sh" namespaces keda secrets
    monitoring_crds
    "$ROOT/infra/install.sh" kubeflow gateway
    ready cert-manager istio-system knative-serving kserve kubeflow auth oauth2-proxy
    ;;
  monitoring)
    # Where Filebeat ships logs; nothing listens there in this test.
    LOGSTASH_HOSTS=127.0.0.1:5044 "$ROOT/infra/install.sh" namespaces secrets monitoring
    ready monitoring
    ;;
  openmetadata)
    "$ROOT/infra/install.sh" namespaces secrets
    monitoring_crds
    "$ROOT/infra/install.sh" databases openmetadata
    ready openmetadata
    ;;
  *)
    echo "unknown part: $part" >&2
    exit 2
    ;;
esac
say "$part installed and ready"
