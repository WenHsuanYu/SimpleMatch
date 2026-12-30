#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cluster_name="${SIMPLEMATCH_KIND_CLUSTER_NAME:-simplematch-live}"
context="kind-$cluster_name"
config="$repo_root/deploy/kind/local-four-node.yaml"
storage_manifest="$repo_root/deploy/kind/local-storageclass.yaml"

create_cluster() {
  kind create cluster --name "$cluster_name" --config "$config"
  kubectl --context "$context" apply -f "$storage_manifest"
  kubectl --context "$context" wait --for=condition=Ready nodes --all --timeout=180s
}

delete_cluster() {
  kind delete cluster --name "$cluster_name"
}

case "${1:-}" in
  create)   create_cluster ;;
  delete)   delete_cluster ;;
  recreate) delete_cluster; create_cluster ;;
  status)   kubectl --context "$context" get nodes -o wide ;;
  *)
    echo "Usage: $0 {create|delete|recreate|status}" >&2
    exit 2
    ;;
esac
