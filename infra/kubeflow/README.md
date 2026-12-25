# Kubeflow 26.10.0 on GKE

`manifests/` is the `kubeflow/manifests` repository (now `community-distribution`)
pinned to tag `26.10.0` as a git submodule. `kustomization.yaml` is an overlay on
it; never edit the submodule.

Included: cert-manager, Istio (CNI, GKE overlay), Knative Serving, Dex, oauth2-proxy
(`m2m-dex-only`), Central Dashboard and Profiles, Pipelines (SeaweedFS artifacts),
KServe and its UI, Katib, Workspaces, Trainer. Not included: Spark Operator, Hub
(MLflow is the model registry), Notebooks v1.

## Install

`../install.sh kubeflow` does all of the following. By hand:

```sh
git submodule update --init infra/kubeflow/manifests
../install.sh secrets            # creates the Secrets this overlay deletes from upstream
while ! kustomize build infra/kubeflow | kubectl apply --server-side --force-conflicts -f -; do
  echo "retrying until CRDs and webhooks are ready"; sleep 20
done
kubectl apply -k infra/kubernetes/kubeflow-config
```

The retry loop is the upstream method: custom resources cannot be applied until
their CRDs and webhooks are up.

## Credentials

Upstream commits a password hash, OIDC client secret, cookie secret and artifact-store
keys. The overlay deletes those Secrets, so Dex and oauth2-proxy do not start until
you create them. `install.sh secrets` generates random values; for the Dex login it
reads a bcrypt hash from `DEX_USER_PASSWORD_HASH` (it never invents a password you
cannot see):

```sh
export DEX_USER_PASSWORD_HASH="$(python3 -c 'import bcrypt,getpass; print(bcrypt.hashpw(getpass.getpass().encode(), bcrypt.gensalt(12)).decode())')"
```

The login name is the static user in the upstream Dex ConfigMap; connect your identity
provider to Dex for anything beyond a demo. The KFP and Katib MySQL instances keep the
upstream `MYSQL_ALLOW_EMPTY_PASSWORD` setting for KFP; they are only reachable in-cluster.

## Access

`https://kubeflow.ducdh.com` goes through `platform-gateway` to `istio-ingressgateway`
(so oauth2-proxy still authenticates). Without DNS:
`kubectl port-forward -n istio-system svc/istio-ingressgateway 8080:80`.

CI submits pipelines with a ServiceAccount token (`kfp-ci`, see
`../kubernetes/kubeflow-config`) through a port-forward to `svc/ml-pipeline`.

## Upgrading from 1.10

Changes taken from the upstream README "Version-Specific Upgrade Notes" (1.10.2 to
26.10.0). An in-place upgrade crosses several releases; for this project a fresh
cluster plus data migration is simpler and is what `install.sh` assumes.

| Step | Change | Action |
|---|---|---|
| 1.10.2 to 1.11.0 | KFP artifact store moves from MinIO to SeaweedFS | delete MinIO, copy objects with any S3 client |
| 26.03 to 26.03.1 | JobSet selector changed (immutable) | `kubectl delete deployment jobset-controller-manager -n kubeflow-system` |
| 26.03 to 26.03.1 | Dashboard 2.0 moved to `kubeflow/dashboard` | delete the old dashboard, profile and admission-webhook objects; never delete the `Profile` CRD |
| 26.03 to 26.03.1 | KServe and its UI move from `kubeflow` to the `kserve` namespace | scale old controllers to 0, apply, then delete old objects |
| 26.03.1 to 26.10.0 | Notebooks v1 and TensorBoard off by default; Workspaces replaces them | recreate notebooks as Workspaces; delete v1 objects before their CRDs |
| 26.03.1 to 26.10.0 | `ml-pipeline-ui` uses `Recreate` | patch the strategy before applying |
| KFP 2.18 | custom roles, artifact endpoints, database preparation | read the KFP 2.18 upgrade guide; legacy cache entries are not reused |

Component versions in this release: Pipelines 2.18.0, KServe 0.21.0, Katib 0.19.0,
Trainer 2.4.0, Istio 1.31.3, Knative 1.24.0, cert-manager 1.21.2.
Exact commands for each step are in `manifests/README.md`.
