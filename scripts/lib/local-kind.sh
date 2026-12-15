#!/usr/bin/env bash

: "${SIMPLEMATCH_KIND_KUBECTL_BIN:=kubectl}"
: "${SIMPLEMATCH_KIND_BIN:=kind}"

simplematch_kind_exists() {
  local cluster_name="$1"
  command -v "$SIMPLEMATCH_KIND_BIN" >/dev/null 2>&1 &&
    "$SIMPLEMATCH_KIND_BIN" get clusters 2>/dev/null | grep -Fxq "$cluster_name"
}

simplematch_kind_nodes() {
  local cluster_name="$1"
  "$SIMPLEMATCH_KIND_BIN" get nodes --name "$cluster_name" 2>/dev/null
}

simplematch_kind_create_disposable_namespace() {
  local context="$1"
  local namespace="$2"
  local managed_by="$3"
  local run_id="$4"
  shift 4
  local -a labels=(
    simplematch.io/lifecycle=disposable
    "simplematch.io/managed-by=${managed_by}"
    "simplematch.io/run-id=${run_id}"
  )
  labels+=("$@")

  simplematch_require_command "$SIMPLEMATCH_KIND_KUBECTL_BIN"
  if "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" get namespace "$namespace" >/dev/null 2>&1; then
    simplematch_warn "namespace already exists: $namespace"
    return 1
  fi

  if [[ "${SIMPLEMATCH_DRY_RUN:-false}" == true ]]; then
    simplematch_quote_command "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" create namespace "$namespace"
    simplematch_quote_command "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" label namespace "$namespace" \
      "${labels[@]}"
    return 0
  fi

  "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" create namespace "$namespace" >/dev/null
  if ! "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" label namespace "$namespace" \
      "${labels[@]}" >/dev/null; then
    simplematch_warn "Could not apply disposable ownership labels to namespace $namespace. Attempting deletion."
    "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" delete namespace "$namespace" \
      --ignore-not-found --wait=true --timeout=120s >/dev/null 2>&1 || true
    return 1
  fi
}

simplematch_kind_namespace_is_disposable() {
  local context="$1"
  local namespace="$2"
  local expected_manager="${3:-}"
  local lifecycle
  local managed_by

  lifecycle="$(
    "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" get namespace "$namespace" \
      -o jsonpath='{.metadata.labels.simplematch\.io/lifecycle}' 2>/dev/null || true
  )"
  [[ "$lifecycle" == disposable ]] || return 1

  if [[ -n "$expected_manager" ]]; then
    managed_by="$(
      "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" get namespace "$namespace" \
        -o jsonpath='{.metadata.labels.simplematch\.io/managed-by}' 2>/dev/null || true
    )"
    [[ "$managed_by" == "$expected_manager" ]] || return 1
  fi
}

simplematch_kind_claim_namespaces() {
  local context="$1"

  "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" get pv \
    -o jsonpath='{range .items[*]}{.spec.claimRef.namespace}{"\n"}{end}' \
    2>/dev/null
}

simplematch_kind_wait_claim_pvs_gone() {
  local context="$1"
  local namespace="$2"
  local timeout_seconds="$3"
  local deadline=$((SECONDS + timeout_seconds))
  local claim_namespaces

  while ((SECONDS < deadline)); do
    if ! claim_namespaces="$(simplematch_kind_claim_namespaces "$context")"; then
      sleep 1
      continue
    fi
    if ! grep -Fxq "$namespace" <<<"$claim_namespaces"; then
      return 0
    fi
    sleep 1
  done

  simplematch_warn "The tool did not observe PV claim cleanup within ${timeout_seconds}s for namespace $namespace"
  return 1
}

simplematch_kind_delete_disposable_namespace() {
  local context="$1"
  local namespace="$2"
  local timeout_seconds="${3:-180}"

  if ! simplematch_kind_namespace_is_disposable "$context" "$namespace"; then
    simplematch_warn "Namespace deletion requires a verified simplematch.io/lifecycle=disposable label: $namespace"
    return 1
  fi

  simplematch_log "Delete disposable namespace $namespace"
  if [[ "${SIMPLEMATCH_DRY_RUN:-false}" == true ]]; then
    simplematch_quote_command "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" delete namespace "$namespace" \
      --ignore-not-found --wait=true --timeout="${timeout_seconds}s"
    return 0
  fi

  "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" delete namespace "$namespace" \
    --ignore-not-found --wait=true --timeout="${timeout_seconds}s" || return 1
  simplematch_kind_wait_claim_pvs_gone "$context" "$namespace" "$timeout_seconds"
}

simplematch_kind_disposable_namespaces() {
  local context="$1"

  "$SIMPLEMATCH_KIND_KUBECTL_BIN" --context "$context" get namespaces \
    -l simplematch.io/lifecycle=disposable \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' \
    2>/dev/null
}

simplematch_kind_delete_disposable_namespaces() {
  local cluster_name="$1"
  local timeout_seconds="${2:-180}"
  local context="kind-${cluster_name}"
  local namespace
  local namespaces
  local cleanup_failed=false

  simplematch_require_command "$SIMPLEMATCH_KIND_KUBECTL_BIN"
  if ! simplematch_kind_exists "$cluster_name"; then
    simplematch_info "The kind cluster is not available to this tool. Skipping namespace cleanup: $cluster_name"
    return 0
  fi

  if ! namespaces="$(simplematch_kind_disposable_namespaces "$context")"; then
    simplematch_warn "failed to list lifecycle-labeled disposable namespaces in $context"
    return 1
  fi
  if [[ -z "$namespaces" ]]; then
    simplematch_info 'No lifecycle-labeled disposable SimpleMatch namespaces found.'
    return 0
  fi

  while IFS= read -r namespace; do
    [[ -n "$namespace" ]] || continue
    simplematch_kind_delete_disposable_namespace \
      "$context" "$namespace" "$timeout_seconds" || cleanup_failed=true
  done <<<"$namespaces"

  [[ "$cleanup_failed" == false ]]
}

simplematch_kind_prune_unused_images() {
  local cluster_name="$1"
  local node
  local nodes

  if ! simplematch_kind_exists "$cluster_name"; then
    simplematch_info "The kind cluster is not available to this tool. Skipping node image prune: $cluster_name"
    return 0
  fi

  nodes="$(simplematch_kind_nodes "$cluster_name")"
  while IFS= read -r node; do
    [[ -n "$node" ]] || continue
    simplematch_info "Pruning unused CRI images on $node"
    if [[ "${SIMPLEMATCH_DRY_RUN:-false}" == true ]]; then
      simplematch_quote_command docker exec "$node" crictl rmi --prune
    elif ! docker exec "$node" crictl rmi --prune; then
      simplematch_warn "CRI image prune failed on $node"
    fi
  done <<<"$nodes"
}
