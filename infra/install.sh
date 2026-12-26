#!/usr/bin/env bash
# Install the platform on the cluster of the current kubectl context.
#   infra/install.sh all
#   infra/install.sh secrets kubeflow ...     (any steps, in the order given)
# Needs kubectl, helm, kustomize, openssl and git; the agents step also needs Go. Chart versions come from
# versions.yaml. Secrets are created once and never overwritten.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
INFRA="$ROOT/infra"
PROFILE_NS=kubeflow-user-example-com
PROFILE_OWNER=user@example.com   # the owner in the overlay's Profile
STEPS=(namespaces keda secrets kubeflow gateway monitoring storage databases features
  strimzi flink streaming airflow mlflow openmetadata serving llm-gateway agents)

# version <key>: the value of a two-space-indented key in versions.yaml.
version() {
  awk -v key="$1:" '$1 == key { gsub(/"/, "", $2); print $2; found = 1; exit }
    END { exit !found }' "$ROOT/versions.yaml"
}

# release <name> <namespace> <repo-url> <chart> <version> [helm args...]
release() {
  local name=$1 namespace=$2 repo=$3 chart=$4 chart_version=$5
  shift 5
  helm upgrade --install "$name" "$chart" --repo "$repo" --version "$chart_version" \
    --namespace "$namespace" --create-namespace --timeout 20m "$@"
}

random() { openssl rand -hex "${1:-24}"; }
fernet_key() { openssl rand -base64 32 | tr '+/' '-_'; }
exists() { kubectl get secret "$2" -n "$1" >/dev/null 2>&1; }
read_key() { kubectl get secret "$2" -n "$1" -o "jsonpath={.data.$3}" | base64 -d; }

# secret <namespace> <name>, with KEY=VALUE lines on stdin (never on a command line).
secret() {
  if exists "$1" "$2"; then
    cat >/dev/null
    return
  fi
  kubectl create secret generic "$2" -n "$1" --from-env-file=/dev/stdin
}

# Create only what is missing: applying a bare manifest over an existing namespace removes the labels
# the namespaces step set, and NetworkPolicies select on them.
ensure_namespace() {
  kubectl get namespace "$1" >/dev/null 2>&1 || kubectl create namespace "$1" >/dev/null
}

step_namespaces() { kubectl apply -k "$INFRA/kubernetes/namespaces"; }

step_secrets() {
  local ns
  for ns in auth oauth2-proxy kubeflow ate-system "$PROFILE_NS"; do ensure_namespace "$ns"; done
  # Kubeflow's profile controller adopts a namespace that already exists only if it names the same
  # owner. Otherwise the profile gets no default-editor account, and no pipeline can run.
  kubectl annotate namespace "$PROFILE_NS" "owner=$PROFILE_OWNER" --overwrite >/dev/null

  # Kubeflow: replaces the well-known credentials the overlay deletes.
  if ! exists auth dex-passwords; then
    : "${DEX_USER_PASSWORD_HASH:?set it to a bcrypt hash, see infra/kubeflow/README.md}"
    secret auth dex-passwords <<<"DEX_USER_PASSWORD=$DEX_USER_PASSWORD_HASH"
  fi
  if ! exists auth dex-oidc-client || ! exists oauth2-proxy oauth2-proxy; then
    local client_secret
    client_secret=$(random)
    secret auth dex-oidc-client <<END
OIDC_CLIENT_ID=kubeflow-oidc-authservice
OIDC_CLIENT_SECRET=$client_secret
END
    secret oauth2-proxy oauth2-proxy <<END
client-id=kubeflow-oidc-authservice
client-secret=$client_secret
cookie-secret=$(random 16)
END
  fi
  secret kubeflow mlpipeline-minio-artifact <<END
accesskey=kfp
secretkey=$(random)
END
  secret kubeflow katib-mysql-secrets <<<"MYSQL_ROOT_PASSWORD=$(random)"

  # ClickHouse (users.xml defines the account "credit", reader.xml the read-only "credit_reader"), the
  # application database owner and the other services' database logins.
  secret data-platform clickhouse-credentials <<END
CLICKHOUSE_USER=credit
CLICKHOUSE_PASSWORD=$(random)
END
  secret data-platform clickhouse-reader-credentials <<END
CLICKHOUSE_READER_USER=credit_reader
CLICKHOUSE_READER_PASSWORD=$(random)
END
  secret data-platform app-db-credentials <<END
APP_DB_USER=credit
APP_DB_PASSWORD=$(random)
END
  # The ClickHouse sink connector runs in the kafka namespace.
  secret kafka clickhouse-credentials <<END
CLICKHOUSE_USER=credit
CLICKHOUSE_PASSWORD=$(read_key data-platform clickhouse-credentials CLICKHOUSE_PASSWORD)
END
  secret data-platform app-db-passwords <<END
AIRFLOW_DB_PASSWORD=$(random)
METABASE_DB_PASSWORD=$(random)
MLFLOW_DB_PASSWORD=$(random)
OPENMETADATA_DB_PASSWORD=$(random)
AGENTS_DB_PASSWORD=$(random)
DEBEZIUM_DB_PASSWORD=$(random)
REVIEW_DB_PASSWORD=$(random)
ANALYTICS_DB_PASSWORD=$(random)
FEAST_DB_PASSWORD=$(random)
KAGENT_OWNER_PASSWORD=$(random)
KAGENT_READWRITE_PASSWORD=$(random)
SUBSTRATE_OWNER_PASSWORD=$(random)
SUBSTRATE_READWRITE_PASSWORD=$(random)
END

  # Feast: its own registry login (schema feast only) and the Redis online store. The hex
  # password needs no URL escaping and holds no comma.
  secret data-platform feast-db-credentials <<END
APP_DB_USER=feast
APP_DB_PASSWORD=$(read_key data-platform app-db-passwords FEAST_DB_PASSWORD)
END
  if ! exists data-platform feast-redis-credentials; then
    local redis_password
    redis_password=$(random)
    secret data-platform feast-redis-credentials <<END
REDIS_PASSWORD=$redis_password
FEAST_REDIS_URL=redis://:$redis_password@feast-redis.data-platform:6379/0
END
  fi

  # The CDC source database, for Debezium (kafka) and the streaming jobs (flink).
  for ns in kafka flink; do
    ensure_namespace "$ns"
    secret "$ns" source-db-credentials <<END
SOURCE_DB_HOST=app-postgres.data-platform
SOURCE_DB_PORT=5432
SOURCE_DB_NAME=homecredit
SOURCE_DB_USER=debezium
SOURCE_DB_PASSWORD=$(read_key data-platform app-db-passwords DEBEZIUM_DB_PASSWORD)
END
  done

  # Object store: one identity, shared through lake-credentials.
  if ! exists data-platform lake-credentials; then
    secret data-platform lake-credentials <<END
AWS_ACCESS_KEY_ID=platform
AWS_SECRET_ACCESS_KEY=$(random)
S3_ENDPOINT_URL=http://seaweedfs-all-in-one.data-platform:8333
END
  fi
  local access secret_key
  access=$(read_key data-platform lake-credentials AWS_ACCESS_KEY_ID)
  secret_key=$(read_key data-platform lake-credentials AWS_SECRET_ACCESS_KEY)
  if ! exists data-platform seaweedfs-s3-config; then
    kubectl create secret generic seaweedfs-s3-config -n data-platform \
      --from-file=seaweedfs_s3_config=<(printf '{"identities":[{"name":"platform","credentials":[{"accessKey":"%s","secretKey":"%s"}],"actions":["Admin","Read","Write","List","Tagging"]}]}' "$access" "$secret_key")
  fi
  for ns in mlflow credit-serving flink "$PROFILE_NS"; do
    secret "$ns" lake-credentials <<END
AWS_ACCESS_KEY_ID=$access
AWS_SECRET_ACCESS_KEY=$secret_key
S3_ENDPOINT_URL=http://seaweedfs-all-in-one.data-platform:8333
END
  done
  secret ate-system ate-snapshot-s3 <<END
AWS_ACCESS_KEY_ID=$access
AWS_SECRET_ACCESS_KEY=$secret_key
END
  secret credit-serving app-db-credentials <<END
APP_DB_USER=credit
APP_DB_PASSWORD=$(read_key data-platform app-db-credentials APP_DB_PASSWORD)
END

  # Airflow.
  secret data-platform airflow-metadata <<<"connection=postgresql://airflow:$(read_key data-platform app-db-passwords AIRFLOW_DB_PASSWORD)@app-postgres.data-platform:5432/airflow"
  secret data-platform airflow-fernet-key <<<"fernet-key=$(fernet_key)"
  secret data-platform airflow-api-secret-key <<<"api-secret-key=$(random 32)"
  secret data-platform airflow-jwt-secret <<<"jwt-secret=$(random 32)"
  secret data-platform airflow-admin <<<"password=$(random 16)"
  secret data-platform metabase-encryption <<<"key=$(random 32)"
  # Metabase's first administrator. The suffix satisfies its password complexity rule.
  secret data-platform metabase-admin <<END
METABASE_ADMIN_EMAIL=${METABASE_ADMIN_EMAIL:-admin@example.com}
METABASE_ADMIN_PASSWORD=$(random 16)-Aa1
END
  # The Metabase account the analytics agent publishes with: the provisioning job creates it,
  # analytics-api signs in with it. Metabase's password rule, as above.
  secret data-platform metabase-publisher <<END
METABASE_PUBLISHER_EMAIL=${METABASE_PUBLISHER_EMAIL:-analytics-publisher@example.com}
METABASE_PUBLISHER_PASSWORD=$(random 16)-Aa1
END
  secret credit-agents metabase-publisher <<END
METABASE_PUBLISHER_EMAIL=$(read_key data-platform metabase-publisher METABASE_PUBLISHER_EMAIL)
METABASE_PUBLISHER_PASSWORD=$(read_key data-platform metabase-publisher METABASE_PUBLISHER_PASSWORD)
END
  # OpenMetadata's ingestion-bot token, available after its first start.
  if [[ -n ${OPENMETADATA_JWT_TOKEN:-} ]]; then
    secret data-platform openmetadata-bot <<<"token=$OPENMETADATA_JWT_TOKEN"
  fi

  secret mlflow mlflow-db <<END
username=mlflow
password=$(read_key data-platform app-db-passwords MLFLOW_DB_PASSWORD)
END

  # OpenMetadata: database login, encryption key and its own JWT signing keys.
  secret openmetadata openmetadata-db <<<"password=$(read_key data-platform app-db-passwords OPENMETADATA_DB_PASSWORD)"
  secret openmetadata openmetadata-fernet <<<"fernet-key=$(fernet_key)"
  if ! exists openmetadata openmetadata-jwt-keys; then
    local keys
    keys=$(mktemp -d)
    openssl genrsa 2048 2>/dev/null | openssl pkcs8 -topk8 -nocrypt -outform DER -out "$keys/private_key.der"
    openssl pkey -inform DER -in "$keys/private_key.der" -pubout -outform DER -out "$keys/public_key.der"
    kubectl create secret generic openmetadata-jwt-keys -n openmetadata --from-file="$keys"
    rm -rf "$keys"
  fi

  secret monitoring grafana-admin <<END
admin-user=admin
admin-password=$(random 16)
END
  if [[ -n ${SLACK_WEBHOOK_URL:-} ]]; then
    secret monitoring alertmanager-slack <<<"webhook-url=$SLACK_WEBHOOK_URL"
  fi

  # kagent and Substrate database logins (roles are created by the agents step).
  local app namespace login url password
  for app in kagent:kagent substrate:ate-system; do
    namespace=${app#*:}
    app=${app%:*}
    ensure_namespace "$namespace"
    for login in owner:ownerConnectionString readwrite:readWriteConnectionString; do
      password=$(read_key data-platform app-db-passwords \
        "$(tr '[:lower:]' '[:upper:]' <<<"${app}_${login%:*}")_PASSWORD")
      url="postgresql://${app}_${login%:*}_user:$password@app-postgres.data-platform.svc.cluster.local:5432/$app?sslmode=disable"
      secret "$namespace" "$app-postgres-${login%:*}" <<<"${login#*:}=$url"
    done
  done

  # Agents.
  local server
  for server in credit-mcp insights-mcp; do
    secret credit-agents "$server-auth" <<<"token=$(random)"
  done
  secret credit-agents credit-agents-app-db <<END
APP_DB_USER=credit_agents
APP_DB_PASSWORD=$(read_key data-platform app-db-passwords AGENTS_DB_PASSWORD)
END
  secret credit-agents credit-review-app-db <<END
APP_DB_USER=credit_review
APP_DB_PASSWORD=$(read_key data-platform app-db-passwords REVIEW_DB_PASSWORD)
END
  secret credit-agents credit-analytics-app-db <<END
APP_DB_USER=analytics
APP_DB_PASSWORD=$(read_key data-platform app-db-passwords ANALYTICS_DB_PASSWORD)
END
  secret credit-agents credit-analytics-auth <<<"ANALYTICS_ANALYST_TOKENS={\"${ANALYTICS_ANALYST:-analyst}\":\"$(random)\"}"
  secret data-platform semantic-mcp-auth <<<"token=$(random)"

  # Bifrost's virtual keys name the traffic class; only agentgateway holds them.
  ensure_namespace llm-gateway
  secret llm-gateway bifrost-secrets <<END
BIFROST_KEY_REVIEW=sk-bf-$(random)
BIFROST_KEY_ANALYTICS=sk-bf-$(random)
BIFROST_ADMIN_USERNAME=admin
BIFROST_ADMIN_PASSWORD=$(random 16)-Aa1
BIFROST_ENCRYPTION_KEY=$(random 32)
END
  # Optional: without it the analytics agent uses the self-hosted model.
  if [[ -n ${EXTERNAL_LLM_API_KEY:-} ]]; then
    secret llm-gateway llm-external <<<"EXTERNAL_LLM_API_KEY=$EXTERNAL_LLM_API_KEY"
  fi
  secret credit-agents credit-review-auth <<<"REVIEW_ANALYST_TOKENS={\"${REVIEW_ANALYST:-analyst}\":\"$(random)\"}"

  # agent-gateway checks each caller's key; the callers get their copy from its Secret.
  secret agent-gateway agent-gateway-secrets <<END
SESSION_KEY=$(random 32)
CREDIT_MCP_TOKEN=$(read_key credit-agents credit-mcp-auth token)
INSIGHTS_MCP_TOKEN=$(read_key credit-agents insights-mcp-auth token)
AGW_KEY_COORDINATOR=$(random)
AGW_KEY_RISK_ANALYST=$(random)
AGW_KEY_POLICY_SPECIALIST=$(random)
AGW_KEY_MONITORING_SPECIALIST=$(random)
AGW_KEY_REVIEW_SERVICE=$(random)
AGW_KEY_ANALYTICS_AGENT=$(random)
SEMANTIC_MCP_TOKEN=$(read_key data-platform semantic-mcp-auth token)
BIFROST_KEY_REVIEW=$(read_key llm-gateway bifrost-secrets BIFROST_KEY_REVIEW)
BIFROST_KEY_ANALYTICS=$(read_key llm-gateway bifrost-secrets BIFROST_KEY_ANALYTICS)
END
  local agent key
  for agent in coordinator review-service analytics-agent; do
    key=$(gateway_key "$agent")
    secret credit-agents "gateway-key-$agent" <<<"apiKey=$key"
  done
  for agent in risk-analyst policy-specialist monitoring-specialist; do
    key=$(gateway_key "$agent")
    secret credit-agents "gateway-key-$agent" <<<"authorization=Bearer $key"
  done
}

gateway_key() {
  local name
  name=$(tr 'a-z-' 'A-Z_' <<<"$1")
  read_key agent-gateway agent-gateway-secrets "AGW_KEY_$name"
}

step_kubeflow() {
  git -C "$ROOT" submodule update --init infra/kubeflow/manifests
  local rendered attempt
  rendered=$(mktemp)
  kustomize build "$INFRA/kubeflow" >"$rendered"
  # The overlay is GKE's, whose nodes keep CNI plugins in /home/kubernetes/bin. Anywhere else the
  # Istio CNI plugin would not be found there, and no new pod could start.
  if [[ $(kubectl get nodes -o 'jsonpath={.items[0].spec.providerID}') != gce://* ]]; then
    sed 's|path: /home/kubernetes/bin$|path: /opt/cni/bin|' "$rendered" >"$rendered.cni"
    mv "$rendered.cni" "$rendered"
  fi
  # Custom resources fail until their CRDs and webhooks are ready, so retry.
  for attempt in $(seq 1 30); do
    kubectl apply --server-side --force-conflicts -f "$rendered" && break
    [[ $attempt -lt 30 ]] || { echo "Kubeflow did not apply cleanly" >&2; exit 1; }
    sleep 20
  done
  rm -f "$rendered"
  kubectl wait --for=condition=Available deployment --all -n kubeflow --timeout=20m
  kubectl apply -k "$INFRA/kubernetes/kubeflow-config"
}

step_gateway() {
  # GKE installs these CRDs itself (gateway_api_config in infra/terraform/gke).
  if ! kubectl get crd httproutes.gateway.networking.k8s.io >/dev/null 2>&1; then
    kubectl apply --server-side -f \
      https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.7.1/standard-install.yaml
  fi
  kubectl apply -k "$INFRA/kubernetes/gateway"
}

step_monitoring() {
  local slack=()
  if exists monitoring alertmanager-slack; then
    slack=(-f "$INFRA/helm/kube-prometheus-stack/values-slack.yaml")
  fi
  release kube-prometheus-stack monitoring https://prometheus-community.github.io/helm-charts \
    kube-prometheus-stack "$(version kube_prometheus_stack)" \
    -f "$INFRA/helm/kube-prometheus-stack/values.yaml" "${slack[@]}" --wait
  release jaeger monitoring https://jaegertracing.github.io/helm-charts \
    jaeger "$(version jaeger_helm_chart)" -f "$INFRA/helm/jaeger/values.yaml" --wait
  release otel-collector monitoring https://open-telemetry.github.io/opentelemetry-helm-charts \
    opentelemetry-collector "$(version opentelemetry_collector_chart)" \
    -f "$INFRA/helm/opentelemetry-collector/values.yaml" --wait
  # The ELK VM's Logstash, e.g. "10.0.2.4:5044".
  if [[ -n ${LOGSTASH_HOSTS:-} ]]; then
    kubectl create configmap filebeat-output -n monitoring "--from-literal=hosts=$LOGSTASH_HOSTS" \
      --dry-run=client -o yaml | kubectl apply -f -
  fi
  kubectl apply -k "$INFRA/kubernetes/observability"
}

step_storage() {
  # Chart 4.59.0 is the release that ships SeaweedFS 4.59.
  release seaweedfs data-platform https://seaweedfs.github.io/seaweedfs/helm \
    seaweedfs "$(version seaweedfs).0" -f "$INFRA/helm/seaweedfs/values.yaml" --wait
}

step_databases() {
  # ClickHouse, the application PostgreSQL, Metabase and the platform-env ConfigMap.
  kubectl apply -k "$INFRA/kubernetes/data-platform"
  kubectl rollout status statefulset/app-postgres -n data-platform --timeout=10m
  kubectl rollout status statefulset/clickhouse -n data-platform --timeout=10m
}

step_features() {
  # Redis and the Feast servers. Definitions are applied and materialized by dp2 in Airflow.
  kubectl apply -k "$INFRA/kubernetes/feast"
  kubectl rollout status statefulset/feast-redis -n data-platform --timeout=10m
}

# Operators for the streaming platform; step_streaming applies the custom resources.
step_strimzi() {
  helm upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator \
    --version "$(version strimzi)" --namespace kafka --create-namespace --timeout 10m --wait
}

step_flink() {
  local flink
  flink=$(version flink_operator)
  # The operator's webhook uses cert-manager, installed by the kubeflow step.
  release flink-kubernetes-operator flink \
    "https://downloads.apache.org/flink/flink-kubernetes-operator-$flink/" \
    flink-kubernetes-operator "$flink" --set 'watchNamespaces={flink}' --wait
}

step_keda() {
  release keda keda https://kedacore.github.io/charts keda "$(version keda)" --wait
}

step_streaming() {
  # Kafka, Connect, schema registry, Kafka UI, the Flink job and the feature writer. The CDC
  # source schema and publication come first: the connector needs them. Kafka UI has no login,
  # so it gets no public route; use kubectl port-forward.
  kubectl apply -f "$INFRA/kubernetes/streaming/source-init.yaml"
  kubectl wait --for=condition=complete job/loan-system-init -n data-platform --timeout=10m
  kubectl apply -k "$INFRA/kubernetes/streaming"
}

step_airflow() {
  # No --wait: the migration and user jobs are post-install hooks.
  release airflow data-platform https://airflow.apache.org airflow \
    "$(version airflow_helm_chart)" -f "$INFRA/helm/airflow/values.yaml"
}

step_mlflow() {
  release mlflow mlflow https://community-charts.github.io/helm-charts mlflow \
    "$(version mlflow_helm_chart)" -f "$INFRA/helm/mlflow/values.yaml" --wait
  # The collector writes the gateway's, the agents' and model serving's traces to experiment 0, which
  # every MLflow database has. Only its name changes here, from "Default".
  kubectl exec -n mlflow deployment/mlflow -- env MLFLOW_DISABLE_TELEMETRY=true python -c \
    'from mlflow import MlflowClient; MlflowClient("http://127.0.0.1:5000").rename_experiment("0", "ai-traces")'
}

step_openmetadata() {
  local repo=https://helm.open-metadata.org
  release openmetadata-dependencies openmetadata "$repo" openmetadata-dependencies \
    "$(version openmetadata_helm_chart)" \
    -f "$INFRA/helm/openmetadata/dependencies-values.yaml" --wait
  release openmetadata openmetadata "$repo" openmetadata \
    "$(version openmetadata_helm_chart)" -f "$INFRA/helm/openmetadata/values.yaml" --wait
}

step_serving() { kubectl apply -k "$INFRA/kubernetes/ml-serving"; }

# The model router behind agentgateway. The external API stays unused until its URL and model name
# are set in llm-gateway/config.json and Secret llm-external holds its key.
step_llm-gateway() {
  kubectl apply -k "$INFRA/kubernetes/llm-gateway"
  kubectl rollout status deployment/bifrost -n llm-gateway --timeout=10m
}

# app_psql <database> [psql args...], SQL on stdin, as the database owner.
app_psql() {
  local database=$1
  shift
  kubectl exec -i -n data-platform statefulset/app-postgres -- \
    psql --no-psqlrc -v ON_ERROR_STOP=1 -U credit -d "$database" "$@"
}

# Upstream role and schema setup. Passwords are read from the pod's environment.
database_roles() {
  local app=$1 script=$2 upper
  upper=$(tr '[:lower:]' '[:upper:]' <<<"$app")
  app_psql "$app" --single-transaction \
    --set="${app}_schema=$app" \
    --set="${app}_owner_role=${app}_owner" \
    --set="${app}_owner_user=${app}_owner_user" \
    --set="${app}_readwrite_role=${app}_readwrite" \
    --set="${app}_readwrite_user=${app}_readwrite_user" \
    --command="\\getenv ${app}_owner_password ${upper}_OWNER_PASSWORD" \
    --command="\\getenv ${app}_readwrite_password ${upper}_READWRITE_PASSWORD" \
    --file=- <"$script"
}

chart() {
  local name=$1 namespace=$2 repo=$3 chart_version=$4
  shift 4
  helm upgrade --install "$name" "oci://ghcr.io/kagent-dev/$repo/helm/$name" \
    --version "$chart_version" --namespace "$namespace" --create-namespace --timeout 10m "$@"
}

# The order of infra/helm/kagent/README.md. Needs a cluster with the feature gates
# listed there, and Go (for Substrate's CA tooling).
step_agents() {
  local src values="$INFRA/helm/kagent" substrate kagent file
  src=$(mktemp -d)
  substrate=$(version substrate)
  kagent=$(version kagent)
  git clone --quiet --depth 1 --branch "v$substrate" https://github.com/kagent-dev/substrate "$src/substrate"
  git clone --quiet --depth 1 --branch "v$kagent" https://github.com/kagent-dev/kagent "$src/kagent"

  chart substrate-crds ate-system substrate "$substrate"
  for file in podcertificate-controller-cas jwt-authority-pool actor-id-ca-pool actor-id-ca-certs \
    egress-mitm-ca-pool api-authentication-config; do
    # Creating a CA that already exists fails; a rerun keeps the first one.
    (cd "$src/substrate" && go run ./cmd/ate-setup create "$file") ||
      echo "warning: ate-setup create $file failed (already present?)" >&2
  done
  chart substrate-podcert podcertificate-controller-system substrate "$substrate" --wait

  database_roles substrate "$src/substrate/pkg/postgressetup/setup.sql"
  database_roles kagent "$src/kagent/go/core/pkg/postgressetup/setup.sql"

  # kagent's API has no authentication: restrict who reaches it before it exists.
  kubectl apply -k "$INFRA/kubernetes/kagent-access"
  chart substrate-atelet ate-system substrate "$substrate" -f "$values/atelet-values.yaml" --wait
  chart substrate ate-system substrate "$substrate" -f "$values/substrate-values.yaml" --wait
  chart kagent-crds kagent kagent "$kagent"
  chart kagent kagent kagent "$kagent" -f "$values/kagent-values.yaml" --wait

  # The MCP servers' read-only role needs the serving, ops and rag tables to exist.
  for file in "$ROOT"/data_platform/ingestion/sql/app_db/*.sql "$ROOT/ai_platform/agents/rag/schema.sql"; do
    app_psql credit <"$file"
  done
  app_psql credit <"$ROOT/ai_platform/agents/rag/reader_role.sql"
  app_psql credit -c 'GRANT credit_agents_reader TO credit_agents'
  app_psql credit <"$ROOT/ai_platform/agents/review/writer_role.sql"
  app_psql credit -c 'GRANT credit_agents_reviewer TO credit_review'
  app_psql credit <"$ROOT/ai_platform/analytics/schema.sql"
  app_psql credit -c 'GRANT credit_analytics TO analytics'
  if kubectl get deployment airflow-scheduler -n data-platform >/dev/null 2>&1; then
    kubectl exec -n data-platform deployment/airflow-scheduler -c scheduler -- \
      sh -c 'airflow dags unpause rag_policy_ingestion && airflow dags trigger rag_policy_ingestion'
  else
    echo "warning: no Airflow yet: the policy specialist finds nothing until rag_policy_ingestion runs" >&2
  fi

  # The gateway first: the agents reach the model and the tools only through it.
  kubectl apply -k "$INFRA/kubernetes/agent-gateway"
  kubectl rollout status deployment/agent-gateway -n agent-gateway --timeout=10m
  kubectl apply -k "$INFRA/kubernetes/agents"
  kubectl apply -k "$INFRA/kubernetes/agents/worker-pool"
  kubectl apply -k "$INFRA/kubernetes/agent-gateway/dashboard"
  rm -rf "$src"
}

[[ $# -gt 0 ]] || { echo "usage: $0 all | ${STEPS[*]}" >&2; exit 2; }
[[ $1 != all ]] || set -- "${STEPS[@]}"
for step in "$@"; do
  declare -F "step_$step" >/dev/null || { echo "unknown step: $step" >&2; exit 2; }
done
for step in "$@"; do
  echo "== $step"
  "step_$step"
done
