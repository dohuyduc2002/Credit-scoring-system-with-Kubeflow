#!/usr/bin/env bash
# Install one part of the platform with infra/install.sh on a throwaway kind cluster and wait until
# every workload is ready.
#   tests/cluster/platform_smoke.sh monitoring|openmetadata
# Needs what agent_smoke.sh needs.
set -euo pipefail

# shellcheck source=tests/cluster/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
part=${1:?monitoring or openmetadata}
CLUSTER="credit-$part"

# The secrets step wants Kubeflow's sign-in hash even where nobody signs in.
export DEX_USER_PASSWORD_HASH=unused-in-this-test

new_cluster
case $part in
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
