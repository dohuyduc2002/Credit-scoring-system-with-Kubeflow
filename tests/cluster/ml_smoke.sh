#!/usr/bin/env bash
# The model's whole life on a throwaway kind cluster, installed with infra/install.sh: synthetic
# data through dbt, features to Redis, training on Kubeflow Pipelines, promotion in MLflow, serving
# with KServe and one prediction from credit-api.
# Needs what agent_smoke.sh needs, htpasswd, and about 14 GB of free memory.
set -euo pipefail

# shellcheck source=tests/cluster/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
CLUSTER=credit-ml
REGISTRY=docker.io/microwave1005
BATCH=2026-12-24

DEX_USER_PASSWORD_HASH=$(htpasswd -bnBC 10 "" "$(openssl rand -hex 16)" | tr -d ':\n')
export DEX_USER_PASSWORD_HASH

diagnose_ml() {
  say "pipeline run"
  kubectl get workflows,pods -n kubeflow-user-example-com
  kubectl get profile kubeflow-user-example-com -o yaml | tail -20
  local pod
  for pod in $(kubectl get pods -n kubeflow-user-example-com -o name | head -12); do
    say "logs $pod"
    kubectl logs -n kubeflow-user-example-com "$pod" --all-containers --tail=30 | cut -c1-600
  done
  say "serving"
  kubectl get inferenceservice,revision -n credit-serving
  kubectl logs -n credit-serving deployment/credit-api --tail=30 | cut -c1-600
}
EXTRA_DIAGNOSTICS=diagnose_ml

# image <name> <Dockerfile>: build it, load it into the cluster and drop the local copy.
image() {
  docker build -q -f "$ROOT/$2" -t "$REGISTRY/$1:0.1.0" "$ROOT"
  kind load docker-image --name "$CLUSTER" "$REGISTRY/$1:0.1.0"
  docker rmi "$REGISTRY/$1:0.1.0" >/dev/null
}

# job <name> <image> <script> [secret]: run a bash script in data-platform with the platform's
# settings; the secret, when given, overrides them. The jobs stand in for Airflow tasks, so they
# carry the label NetworkPolicies admit those by.
# The service account is the one Airflow's retraining tasks use, which may submit pipeline runs.
job() {
  say "job $1"
  kubectl apply -f - <<END
apiVersion: batch/v1
kind: Job
metadata: {name: $1, namespace: data-platform}
spec:
  backoffLimit: 0
  template:
    metadata:
      labels: {app: $1, tier: airflow}
    spec:
      restartPolicy: Never
      serviceAccountName: airflow-worker
      securityContext: {runAsNonRoot: true, runAsUser: 10001, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: run
          image: $REGISTRY/$2:0.1.0
          command: [bash, -ec]
          args: [$(python3 -c 'import json, sys; print(json.dumps(sys.argv[1]))' "$3")]
          envFrom:
            - configMapRef: {name: platform-env}
            - secretRef: {name: clickhouse-credentials}
            - secretRef: {name: app-db-credentials}
            - secretRef: {name: lake-credentials}
            - secretRef: {name: feast-redis-credentials}
            ${4:+- secretRef: {name: $4\}}
          env:
            - {name: KF_PIPELINES_SA_TOKEN_PATH, value: /var/run/kfp/token}
          resources:
            requests: {cpu: 5m, memory: 32Mi}
            limits: {cpu: "2", memory: 3Gi}
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
          volumeMounts: [{name: kfp-token, mountPath: /var/run/kfp, readOnly: true}]
      volumes:
        - name: kfp-token
          projected:
            sources:
              - serviceAccountToken: {path: token, audience: pipelines.kubeflow.org}
END
  local state
  for _ in $(seq 240); do
    state=$(kubectl get job "$1" -n data-platform -o jsonpath='{.status.succeeded}/{.status.failed}')
    [ "$state" = / ] || break
    sleep 10
  done
  kubectl logs -n data-platform "job/$1" --tail=25 | cut -c1-400
  [ "$state" = 1/ ] || {
    echo "job $1 did not succeed" >&2
    return 1
  }
}

new_cluster
say "install Kubeflow and the platform"
"$ROOT/infra/install.sh" namespaces keda secrets
monitoring_crds
"$ROOT/infra/install.sh" kubeflow gateway
ready cert-manager istio-system knative-serving kserve kubeflow auth oauth2-proxy
"$ROOT/infra/install.sh" storage databases features mlflow
# Not part of this path, and the node's memory is wanted for training.
kubectl delete deployment metabase semantic-mcp -n data-platform
kubectl delete job metabase-dashboard -n data-platform --ignore-not-found

say "build and load the images"
image credit-data-platform infra/docker/data-platform.Dockerfile
image credit-features ai_platform/features/Dockerfile
image credit-ml ai_platform/ml/Dockerfile
image credit-scorer ai_platform/serving/Dockerfile
image credit-api ai_platform/inference/Dockerfile
kubectl create serviceaccount airflow-worker -n data-platform

job data credit-data-platform "
I='python -m data_platform.ingestion'
python seed.py --batch-id $BATCH --rows 20000 | tail -1
\$I init
\$I load --source s3://credit-lake/landing/$BATCH --batch-id $BATCH | tail -2
\$I load-policies
(cd data_platform/dbt && dbt build --profiles-dir . --target-path /tmp/target --log-path /tmp/logs | tail -4)
\$I publish-metrics | tail -2
\$I publish-serving | tail -2
\$I export-snapshot"
snapshot=$(kubectl logs -n data-platform job/data | grep -o 's3://[^"]*snapshots/training/[0-9a-f]*' | tail -1)
[ -n "$snapshot" ] || { echo "no training snapshot was written" >&2; exit 1; }

job features credit-features "
python -m ai_platform.features apply
python -m ai_platform.features materialize" feast-db-credentials

job training credit-ml "
python -m ai_platform.ml.pipelines.submit --snapshot-uri $snapshot --trials 1 --wait 2400"

job promotion credit-ml "
MLFLOW_TRACKING_URI=http://mlflow.mlflow:5000 python -m ai_platform.ml.tracking promote"

say "serve the champion"
# The images are only on this node: Knative must not ask Docker Hub for their digests.
kubectl patch configmap config-deployment -n knative-serving --type merge \
  -p '{"data":{"registries-skipping-tag-resolving":"index.docker.io,docker.io"}}'
"$ROOT/infra/install.sh" serving
# The self-hosted language model is another download of several gigabytes and plays no part here.
kubectl delete inferenceservice credit-llm -n credit-serving
kubectl wait --for=condition=Ready inferenceservice/credit-scorer -n credit-serving --timeout=15m
kubectl rollout status deployment/credit-api -n credit-serving --timeout=10m

job predict credit-data-platform "
python - <<'P'
import json, urllib.request as u
body = json.dumps({'sk_id_curr': 100001}).encode()
request = u.Request('http://credit-api.credit-serving:8000/v1/predictions/by-id', data=body,
                    headers={'content-type': 'application/json'})
prediction = json.load(u.urlopen(request, timeout=60))['predictions'][0]
assert 0 <= prediction['probability_default'] <= 1, prediction
assert prediction['model_name'] == 'credit-underwriting', prediction
print('prediction', json.dumps(prediction))
P"
say "trained on Kubeflow Pipelines, served by KServe, and credit-api answered"
