#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/k8s-dev-down.sh [--cluster NAME] [--delete-cluster]
Deletes all disposable SimpleMatch namespaces (and optionally the kind cluster).
EOF
}

cluster="${SIMPLEMATCH_KIND_CLUSTER:-simplematch-local}"
delete_cluster=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --cluster) cluster="$2"; shift 2 ;;
    --delete-cluster) delete_cluster=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done

if kind get clusters 2>/dev/null | grep -Fxq "${cluster}"; then
  kubectl --context "kind-${cluster}" delete namespace \
    -l simplematch.io/lifecycle=disposable --wait=true --timeout=180s
  if [[ "${delete_cluster}" == true ]]; then
    kind delete cluster --name "${cluster}"
  fi
fi
