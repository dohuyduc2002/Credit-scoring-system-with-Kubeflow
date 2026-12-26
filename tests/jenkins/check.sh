#!/usr/bin/env bash
# The Jenkins setup, without Jenkins' credentials: build the controller and agent images, have the
# running controller validate the Jenkinsfile, and run test suites inside the agent image the way
# the pipeline's CI stage does. The build, train and release stages need secrets and a cluster.
# Needs docker and curl.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CONTROLLER=credit-jenkins:check
AGENT=credit-jenkins-agent:check
NAME=credit-jenkins-check
work=$(mktemp -d)
cleanup() {
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  # The suites' files belong to the agent image's user, so root in a container removes them.
  docker run --rm -u 0 -v "$work:/work" --entrypoint rm "$AGENT" -rf /work/repo >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

docker build -q -f "$ROOT/infra/jenkins/Dockerfile.controller" -t "$CONTROLLER" "$ROOT/infra/jenkins"
docker build -q -f "$ROOT/infra/jenkins/Dockerfile.agent" -t "$AGENT" "$ROOT/infra/jenkins"

# No setup wizard and so no login: reachable from this host only, and gone when the script ends.
docker run -d --name "$NAME" -p 127.0.0.1:8080:8080 \
  -e JAVA_OPTS=-Djenkins.install.runSetupWizard=false "$CONTROLLER" >/dev/null
url=http://127.0.0.1:8080
for _ in $(seq 60); do
  curl -fs -o /dev/null "$url/login" && break
  sleep 5
done
# A crumb is bound to the session that asked for it.
crumb=$(curl -fsS -c "$work/cookies" "$url/crumbIssuer/api/xml?xpath=concat(//crumbRequestField,\":\",//crumb)")
verdict=$(curl -fsS -b "$work/cookies" -H "$crumb" -F "jenkinsfile=<$ROOT/Jenkinsfile" \
  "$url/pipeline-model-converter/validate")
echo "$verdict"
[[ $verdict == *"successfully validated"* ]]

# A copy, so that the suites' caches and virtualenvs are owned by the agent's user.
git clone -q --recurse-submodules "$ROOT" "$work/repo"
chmod -R a+rwX "$work"
docker run --rm -v "$work/repo:/src" -w /src -e HOME=/tmp "$AGENT" \
  bash -ec 'git config --global --add safe.directory "*"; make lint test-infra test-agents test-features'
echo "Jenkins: the Jenkinsfile is valid and the suites pass in the agent image"
