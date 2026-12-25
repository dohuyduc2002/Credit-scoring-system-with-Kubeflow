#!/usr/bin/env bash
# Pinned manifest tools for CI, checked against each release's checksum file.
# Usage: install-tools.sh <bin directory> [kubectl] [clickhouse] [agentgateway]
set -euo pipefail

bin=$(realpath -m "$1")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$bin"
cd "$work"

fetch() {
  local release=$1 checksums=$2 archive=$3 tool=$4
  curl -fsSLO "$release/$archive"
  curl -fsSL "$release/$checksums" | grep " $archive\$" | sha256sum -c -
  tar -xzf "$archive" -C "$bin" "$tool"
}

fetch https://github.com/kubernetes-sigs/kustomize/releases/download/kustomize%2Fv5.7.1 \
  checksums.txt kustomize_v5.7.1_linux_amd64.tar.gz kustomize
fetch https://github.com/yannh/kubeconform/releases/download/v0.7.0 \
  CHECKSUMS kubeconform-linux-amd64.tar.gz kubeconform

for extra in "${@:2}"; do
  case $extra in
    kubectl)
      url=https://dl.k8s.io/release/v1.37.4/bin/linux/amd64/kubectl
      curl -fsSLO "$url"
      echo "$(curl -fsSL "$url.sha256")  kubectl" | sha256sum -c -
      install -m 0755 kubectl "$bin/kubectl"
      ;;
    clickhouse)
      version=26.12.6.9
      archive=clickhouse-common-static-$version-amd64.tgz
      url=https://github.com/ClickHouse/ClickHouse/releases/download/v$version-stable/$archive
      curl -fsSLO "$url"
      curl -fsSL "$url.sha512" | sha512sum -c -
      tar -xzf "$archive" "clickhouse-common-static-$version/usr/bin/clickhouse"
      install -m 0755 "clickhouse-common-static-$version/usr/bin/clickhouse" "$bin/clickhouse"
      ;;
    agentgateway)
      url=https://github.com/agentgateway/agentgateway/releases/download/v1.8.1/agentgateway-linux-amd64
      curl -fsSLO "$url"
      # The release's .sha256 names the file with its build directory.
      echo "$(curl -fsSL "$url.sha256" | cut -d' ' -f1)  agentgateway-linux-amd64" | sha256sum -c -
      install -m 0755 agentgateway-linux-amd64 "$bin/agentgateway"
      ;;
    *) echo "unknown tool: $extra" >&2; exit 2 ;;
  esac
done
