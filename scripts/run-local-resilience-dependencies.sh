#!/usr/bin/env bash
set -Eeuo pipefail
IFS=$'\n\t'

# Focused lifecycle diagnostics for the local PostgreSQL and Kafka
# dependencies. The command deliberately consumes an existing, disposable
# namespace; it never applies manifests, changes offsets, or deletes a cluster.

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
# shellcheck source=scripts/lib/local-common.sh
source "$script_dir/lib/local-common.sh"
# shellcheck source=scripts/lib/local-kind.sh
source "$script_dir/lib/local-kind.sh"
readonly RESILIENCE_DEPENDENCY_KAFKA_CLUSTER_ID='5L6g3nShT-eMCtK--X86sw'

cluster_name="${SIMPLEMATCH_KIND_CLUSTER_NAME:-simplematch-live}"
context="${SIMPLEMATCH_KUBE_CONTEXT:-kind-$cluster_name}"
context_explicit=false
[[ -n "${SIMPLEMATCH_KUBE_CONTEXT:-}" ]] && context_explicit=true
namespace="${SIMPLEMATCH_RESILIENCE_NAMESPACE:-}"
namespace_run_id="${SIMPLEMATCH_RESILIENCE_NAMESPACE_RUN_ID:-}"
component=""
fault_mode=worker-stop
deadline_seconds=300
preflight_timeout_seconds=60
control_plane_stability_window_seconds=5
cleanup_timeout_seconds=30
evidence_dir="${SIMPLEMATCH_RESILIENCE_DEPENDENCY_EVIDENCE_DIR:-}"
dry_run=false

run_id="$(date -u +%Y%m%dt%H%M%sz)-$$"
deadline_at_seconds=0
worker_node=""
worker_container_id=""
worker_stopped=false
marker_topic=""
marker_topic_created=false
kafka_marker_pod=""
marker_key=""
marker_value=""
postgres_marker_run_id=""
postgres_pod=""
emergency_cleanup_running=false
cleanup_deadline_at_seconds=0

usage() {
  cat <<'EOF_USAGE'
Usage:
  scripts/run-local-resilience-dependencies.sh \
    --component postgresql|kafka --namespace NAME [options]

Options:
  --component NAME       Dependency to exercise (required).
  --namespace NAME       Existing lifecycle-labelled disposable namespace (required).
  --context NAME         Kubernetes context (default: kind-simplematch-live).
  --cluster NAME         Canonical kind cluster name (default: simplematch-live).
  --namespace-run-id ID  Require this exact namespace run-id label.
  --fault-mode MODE      worker-stop (default) or pod-restart.
  --deadline-seconds N   One monotonic deadline for the dynamic case (default: 300).
  --evidence-dir PATH    Empty directory for bounded native diagnostics.
  --dry-run              Print the preflight and fault plan without changing state.

The diagnostic validates exact Pod/Node/PVC/PV identity and component-specific
data contracts. It is local diagnostic evidence, not a full-local certification
PASS and not a claim of cross-node storage HA.
EOF_USAGE
}

die() {
  printf 'Dependency resilience diagnostic: %s\n' "$*" >&2
  exit 1
}

check_deadline() {
  [[ "$deadline_at_seconds" -gt 0 ]] || return 0
  (( SECONDS < deadline_at_seconds )) || die "dynamic case exceeded the ${deadline_seconds}s deadline"
}

run_bounded() {
  local remaining status command_name="${1:-command}"

  check_deadline
  if (( deadline_at_seconds > 0 )); then
    remaining=$((deadline_at_seconds - SECONDS))
  else
    remaining="$preflight_timeout_seconds"
  fi
  (( remaining > 0 )) || {
    printf 'dynamic case exceeded the %ss deadline\n' "$deadline_seconds" >&2
    return 124
  }
  if timeout --foreground "${remaining}s" "$@"; then
    return 0
  else
    status="$?"
  fi
  if (( status == 124 )); then
    printf 'bounded command timed out: %s\n' "$command_name" >&2
  fi
  return "$status"
}

run_cleanup_bounded() {
  local remaining
  if (( cleanup_deadline_at_seconds == 0 )); then
    cleanup_deadline_at_seconds=$((SECONDS + cleanup_timeout_seconds))
  fi
  remaining=$((cleanup_deadline_at_seconds - SECONDS))
  (( remaining > 0 )) || return 124
  timeout --foreground "${remaining}s" "$@"
}

bounded_sleep() {
  run_bounded sleep "$1"
}

kube() {
  check_deadline
  run_bounded kubectl --context "$context" "$@"
}

kns() {
  check_deadline
  run_bounded kubectl --context "$context" -n "$namespace" "$@"
}

cleanup_kns() {
  run_cleanup_bounded kubectl --context "$context" -n "$namespace" "$@"
}

cleanup_kafka_marker() {
  local topics

  cleanup_kns exec "$kafka_marker_pod" -c kafka -- \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --delete --if-exists --topic "$marker_topic" >/dev/null 2>&1 || return 1
  topics="$(cleanup_kns exec "$kafka_marker_pod" -c kafka -- \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list)" || return 1
  ! grep -Fxq "$marker_topic" <<<"$topics"
}

cleanup_postgres_marker() {
  local sql output remaining

  [[ -n "$postgres_marker_run_id" ]] || return 0
  [[ -n "$postgres_pod" ]] || return 1
  sql="DELETE FROM risk_service.local_resilience_marker
WHERE run_id = '$postgres_marker_run_id' AND marker_value = '$marker_value';
SELECT count(*) FROM risk_service.local_resilience_marker
WHERE run_id = '$postgres_marker_run_id' AND marker_value = '$marker_value';"
  output="$(run_cleanup_bounded kubectl --context "$context" -n "$namespace" exec \
    "$postgres_pod" -c postgres -- psql --username=simplematch --dbname=simplematch \
    --no-psqlrc --tuples-only --no-align --set=ON_ERROR_STOP=1 --command "$sql")" ||
    return 1
  remaining="$(tail -n 1 <<<"$output" | tr -d '[:space:]')"
  [[ "$remaining" == 0 ]] || return 1
  postgres_marker_run_id=""
}

emergency_cleanup() {
  local status="$?"
  local cleanup_status=0
  [[ "$emergency_cleanup_running" == false ]] || exit "$status"
  emergency_cleanup_running=true
  set +e
  cleanup_deadline_at_seconds=$((SECONDS + cleanup_timeout_seconds))
  if [[ "$worker_stopped" == true && -n "$worker_node" ]]; then
    if ! run_cleanup_bounded docker start "$worker_node" >/dev/null 2>&1; then
      printf '%s\n' 'could not restore worker during cleanup' >&2
      cleanup_status=1
    fi
  fi
  if [[ "$marker_topic_created" == true && -n "$marker_topic" && -n "$kafka_marker_pod" ]]; then
    if ! cleanup_kafka_marker; then
      printf '%s\n' 'could not clean up Kafka marker during cleanup' >&2
      cleanup_status=1
    fi
  fi
  if [[ -n "$postgres_marker_run_id" ]]; then
    cleanup_postgres_marker || {
      printf '%s\n' 'could not clean up PostgreSQL durable marker during cleanup' >&2
      cleanup_status=1
    }
  fi
  if (( cleanup_status != 0 )); then
    status=1
  fi
  trap - EXIT
  exit "$status"
}

require_tools() {
  local tool
  for tool in docker kind kubectl jq timeout; do
    command -v "$tool" >/dev/null 2>&1 || die "$tool is required"
  done
  run_bounded docker info >/dev/null 2>&1 || die 'Docker daemon is not reachable'
}

validate_namespace() {
  local namespace_json labels_manager labels_run_id

  namespace_json="$(kube get namespace "$namespace" -o json)" ||
    die "namespace is not available: $namespace"
  jq -e '
    .metadata.labels["simplematch.io/lifecycle"] == "disposable" and
    (.metadata.labels["simplematch.io/managed-by"] == "local-resilience" or
     .metadata.labels["simplematch.io/managed-by"] == "local-production-like-certification") and
    (.metadata.labels["simplematch.io/run-id"] | type == "string" and length > 0)
  ' <<<"$namespace_json" >/dev/null ||
    die "namespace is not an owned disposable resilience/certification namespace: $namespace"
  labels_manager="$(jq -r '.metadata.labels["simplematch.io/managed-by"]' <<<"$namespace_json")"
  labels_run_id="$(jq -r '.metadata.labels["simplematch.io/run-id"]' <<<"$namespace_json")"
  [[ "$labels_run_id" =~ ^[A-Za-z0-9._-]+$ ]] ||
    die 'namespace run-id contains unsupported characters'
  [[ -n "$namespace_run_id" ]] ||
    die 'namespace-run-id is required for fault injection'
  [[ "$labels_run_id" == "$namespace_run_id" ]] ||
    die "namespace belongs to run $labels_run_id, not $namespace_run_id"
  namespace_run_id="$labels_run_id"
  marker_value="${namespace_run_id}-${component}-${run_id}"
  marker_key="simplematch-resilience-${run_id}"
  marker_topic="simplematch-resilience-${run_id}"
  simplematch_info "Using $labels_manager namespace $namespace (run $namespace_run_id)."
}

validate_cluster_preflight() {
  local nodes_json available_contexts worker_count ready_workers control_plane_count
  local worker_nodes_json worker_index node_json node_name ready_state

  available_contexts="$(run_bounded kubectl config get-contexts -o name 2>/dev/null || true)"
  grep -Fxq "$context" <<<"$available_contexts" ||
    die "Kubernetes context is not configured: $context"
  run_bounded kind get clusters | grep -Fxq "$cluster_name" ||
    die "canonical kind cluster is not available: $cluster_name"
  nodes_json="$(kube get nodes -o json)" || die 'could not read canonical kind nodes'
  worker_nodes_json="$(jq -c '[.items[] | select(.metadata.labels["simplematch.io/node-pool"] == "local-resilience")]' <<<"$nodes_json")" ||
    die 'canonical kind node JSON is invalid'
  worker_count="$(jq 'length' <<<"$worker_nodes_json")"
  ready_workers=0
  for ((worker_index = 0; worker_index < worker_count; worker_index++)); do
    node_json="$(jq -c --argjson index "$worker_index" '.[$index]' <<<"$worker_nodes_json")" ||
      die 'canonical worker JSON is invalid'
    node_name="$(jq -er '.metadata.name // error("node name is missing")' <<<"$node_json")" ||
      die 'canonical worker JSON is missing a node name'
    if ! ready_state="$(simplematch_kind_node_readiness_state "$node_json")"; then
      die "worker readiness JSON is invalid: $node_name"
    fi
    [[ "$ready_state" == true ]] && ((ready_workers += 1))
  done
  control_plane_count="$(jq '[.items[] | select(.metadata.labels["node-role.kubernetes.io/control-plane"] == "")] | length' <<<"$nodes_json")"
  [[ "$(jq '.items | length' <<<"$nodes_json")" == 4 && "$worker_count" == 3 &&
    "$ready_workers" == 3 && "$control_plane_count" == 1 ]] ||
    die 'canonical topology is not one control plane plus three Ready workers'
  simplematch_kind_validate_control_plane_stability \
    "$context" "$control_plane_stability_window_seconds" \
    "$preflight_timeout_seconds" "$evidence_dir/control-plane" \
    "$preflight_timeout_seconds" ||
    die 'canonical control plane is not stable for the required preflight window'
}

prepare_evidence_dir() {
  local existing
  evidence_dir="${evidence_dir:-$repo_root/out/resilience/dependencies-$run_id}"
  if [[ -e "$evidence_dir" ]]; then
    existing="$(find "$evidence_dir" -mindepth 1 -maxdepth 1 -print -quit 2>/dev/null || true)"
    [[ -z "$existing" ]] || die "evidence directory must be empty: $evidence_dir"
  fi
  mkdir -p "$evidence_dir"
}

node_slot() {
  local node="$1"
  kube get node "$node" -o json | jq -er '.metadata.labels["simplematch.io/worker-slot"] // empty'
}

assert_pv_node_affinity() {
  local pv="$1" node="$2" pv_json
  pv_json="$(kube get pv "$pv" -o json)" || die "could not read PV $pv"
  jq -e --arg node "$node" '
    any(.spec.nodeAffinity.required.nodeSelectorTerms[]?.matchExpressions[]?;
      .key == "kubernetes.io/hostname" and any(.values[]?; . == $node))
  ' <<<"$pv_json" >/dev/null || die "PV $pv has no node affinity for $node"
}

assert_worker_node() {
  local node="$1" expected_slot="${2:-}"
  local node_json node_pool slot role cluster

  node_json="$(kube get node "$node" -o json)" || die "worker node is missing: $node"
  node_pool="$(jq -r '.metadata.labels["simplematch.io/node-pool"] // empty' <<<"$node_json")"
  slot="$(jq -r '.metadata.labels["simplematch.io/worker-slot"] // empty' <<<"$node_json")"
  [[ "$node_pool" == local-resilience ]] || die "target node is outside local-resilience: $node"
  [[ -z "$expected_slot" || "$slot" == "$expected_slot" ]] ||
    die "target node $node has slot $slot, expected $expected_slot"
  cluster="$(run_bounded docker inspect --format '{{index .Config.Labels "io.x-k8s.kind.cluster"}}' "$node" 2>/dev/null || true)"
  role="$(run_bounded docker inspect --format '{{index .Config.Labels "io.x-k8s.kind.role"}}' "$node" 2>/dev/null || true)"
  [[ "$cluster" == "$cluster_name" && "$role" == worker ]] ||
    die "target node is not a worker owned by $cluster_name: $node"
}

wait_for_node_ready() {
  local node="$1" node_json ready
  while true; do
    check_deadline
    node_json="$(kube get node "$node" -o json 2>/dev/null || true)"
    if [[ -z "$node_json" ]]; then
      bounded_sleep 2
      continue
    fi
    if ! ready="$(simplematch_kind_node_readiness_state "$node_json")"; then
      die "worker readiness JSON is invalid: $node"
    fi
    [[ "$ready" == true ]] && return 0
    bounded_sleep 2
  done
}

wait_for_node_not_ready() {
  local node="$1" node_json ready
  while true; do
    check_deadline
    if ! node_json="$(kube get node "$node" -o json)"; then
      die "could not read readiness for worker $node"
    fi
    if ! ready="$(simplematch_kind_node_readiness_state "$node_json")"; then
      die "worker readiness JSON is invalid: $node"
    fi
    if [[ "$ready" == false || "$ready" == unknown ]]; then
      return 0
    fi
    bounded_sleep 2
  done
}

wait_for_postgres_pod_ready() {
  local previous_uid="$1" pod_json ready uid
  while true; do
    check_deadline
    pod_json="$(kns get pod postgres-0 -o json 2>/dev/null || true)"
    ready="$(jq -r 'any(.status.conditions[]?; .type == "Ready" and .status == "True")' <<<"$pod_json" 2>/dev/null || true)"
    uid="$(jq -r '.metadata.uid // empty' <<<"$pod_json" 2>/dev/null || true)"
    if [[ "$ready" == true && -n "$uid" && ( -z "$previous_uid" || "$uid" != "$previous_uid" ) ]]; then
      return 0
    fi
    bounded_sleep 2
  done
}

wait_for_kafka_set_ready() {
  local previous_uid="$1" pods_json ready_count target_uid
  while true; do
    check_deadline
    pods_json="$(kns get pods -l app.kubernetes.io/name=kafka,app.kubernetes.io/component=broker -o json 2>/dev/null || true)"
    ready_count="$(jq '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length' <<<"$pods_json" 2>/dev/null || true)"
    target_uid="$(jq -r '.items[]? | select(.metadata.name == "kafka-1") | .metadata.uid // empty' <<<"$pods_json" 2>/dev/null || true)"
    if [[ "$ready_count" == 3 && -n "$target_uid" && ( -z "$previous_uid" || "$target_uid" != "$previous_uid" ) ]]; then
      return 0
    fi
    bounded_sleep 2
  done
}

inject_fault() {
  local target_pod="$1"
  local target_node="$2"

  if [[ "$fault_mode" == pod-restart ]]; then
    kns delete pod "$target_pod" --wait=false >/dev/null ||
      die "could not request Pod restart for $target_pod"
    return 0
  fi

  worker_node="$target_node"
  assert_worker_node "$worker_node"
  worker_container_id="$(run_bounded docker inspect --format '{{.Id}}' "$worker_node" 2>/dev/null || true)"
  [[ "$worker_container_id" =~ ^[0-9a-f]{64}$ ]] ||
    die "worker container identity is incomplete: $worker_node"
  worker_stopped=true
  run_bounded docker stop --time 0 "$worker_node" >/dev/null || die "could not stop worker $worker_node"
  wait_for_node_not_ready "$worker_node"
}

restore_worker() {
  local worker_container_id_after
  [[ "$worker_stopped" == true ]] || return 0
  run_bounded docker start "$worker_node" >/dev/null || die "could not restart worker $worker_node"
  worker_container_id_after="$(run_bounded docker inspect --format '{{.Id}}' "$worker_node" 2>/dev/null || true)"
  [[ "$worker_container_id_after" == "$worker_container_id" ]] ||
    die 'worker restart returned a different Docker container identity'
  worker_stopped=false
  wait_for_node_ready "$worker_node"
}

postgres_query() {
  local query="$1"
  kns exec "$postgres_pod" -c postgres -- psql \
    --username=simplematch --dbname=simplematch --no-psqlrc \
    --tuples-only --no-align --set=ON_ERROR_STOP=1 --command "$query"
}

capture_postgres_identity() {
  local destination_name="$1"
  local pods_json pod_json pod node uid slot pvc pvc_json pv ready
  pods_json="$(kns get pods -l app.kubernetes.io/name=postgres -o json)" || die 'could not read PostgreSQL Pods'
  pod_json="$(jq -e '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | if length == 1 then .[0] else empty end' <<<"$pods_json")" ||
    die 'PostgreSQL must have exactly one Ready Pod'
  pod="$(jq -r '.metadata.name' <<<"$pod_json")"
  [[ "$pod" == postgres-0 ]] || die "unexpected PostgreSQL Pod identity: $pod"
  node="$(jq -r '.spec.nodeName // empty' <<<"$pod_json")"
  uid="$(jq -r '.metadata.uid // empty' <<<"$pod_json")"
  slot="$(node_slot "$node")" || die "PostgreSQL node has no worker slot: $node"
  [[ "$slot" == 0 ]] || die "PostgreSQL is not on worker slot 0: $node"
  pvc="$(jq -er '.spec.volumes[] | select(.name == "postgres-data") | .persistentVolumeClaim.claimName' <<<"$pod_json")" ||
    die 'PostgreSQL Pod has no postgres-data PVC'
  pvc_json="$(kns get pvc "$pvc" -o json)" || die "could not read PostgreSQL PVC $pvc"
  [[ "$(jq -r '.status.phase' <<<"$pvc_json")" == Bound ]] || die "PostgreSQL PVC is not Bound: $pvc"
  pv="$(jq -r '.spec.volumeName // empty' <<<"$pvc_json")"
  [[ -n "$pv" ]] || die "PostgreSQL PVC has no PV: $pvc"
  assert_pv_node_affinity "$pv" "$node"
  ready="$(jq -r 'any(.status.conditions[]?; .type == "Ready" and .status == "True")' <<<"$pod_json")"
  [[ "$ready" == true && -n "$uid" && -n "$node" ]] || die 'PostgreSQL identity is incomplete'
  printf -v "$destination_name" '%s' "$(jq -n \
    --arg pod "$pod" --arg pod_uid "$uid" --arg node "$node" \
    --arg pvc "$pvc" --arg pv "$pv" \
    '{pod:$pod,pod_uid:$pod_uid,node:$node,pvc:$pvc,pv:$pv}')"
  postgres_pod="$pod"
}

assert_postgres_no_cross_node_replacement() {
  local owner_node="$1" pods_json

  pods_json="$(kns get pods -l app.kubernetes.io/name=postgres -o json)" ||
    die 'could not inspect PostgreSQL Pods during owner-worker loss'
  jq -e --arg owner_node "$owner_node" '
    (.items | type == "array") and
    all(.items[]?; ((.spec.nodeName // "") == "" or .spec.nodeName == $owner_node))
  ' <<<"$pods_json" >/dev/null ||
    die 'PostgreSQL produced a Pod assigned to another worker during owner-worker loss'
}

run_postgresql() {
  local before after marker_before marker_after
  local target_node target_pod previous_uid=""
  local sql

  wait_for_postgres_pod_ready ""
  capture_postgres_identity before
  target_pod="$(jq -r '.pod' <<<"$before")"
  target_node="$(jq -r '.node' <<<"$before")"
  postgres_marker_run_id="$run_id"
  sql="INSERT INTO risk_service.local_resilience_marker(run_id, marker_value, created_at_unix_ms)
VALUES ('$postgres_marker_run_id', '$marker_value', (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint)
ON CONFLICT (run_id) DO UPDATE SET marker_value = EXCLUDED.marker_value,
                                    created_at_unix_ms = EXCLUDED.created_at_unix_ms;
SELECT count(*) FROM risk_service.local_resilience_marker
WHERE run_id = '$postgres_marker_run_id' AND marker_value = '$marker_value';"
  marker_before="$(postgres_query "$sql" | tail -n 1 | tr -d '[:space:]')" || die 'could not write PostgreSQL durable marker'
  [[ "$marker_before" == 1 ]] || die 'PostgreSQL durable marker was not committed'

  inject_fault "$target_pod" "$target_node"
  if [[ "$fault_mode" == worker-stop ]]; then
    assert_postgres_no_cross_node_replacement "$target_node"
  fi
  restore_worker
  [[ "$fault_mode" == pod-restart ]] && previous_uid="$(jq -r '.pod_uid' <<<"$before")"
  wait_for_postgres_pod_ready "$previous_uid"
  capture_postgres_identity after
  marker_after="$(postgres_query "SELECT count(*) FROM risk_service.local_resilience_marker WHERE run_id = '$postgres_marker_run_id' AND marker_value = '$marker_value';" | tr -d '[:space:]')" ||
    die 'could not read PostgreSQL durable marker after recovery'
  [[ "$marker_after" == 1 ]] || die 'PostgreSQL durable marker disappeared after recovery'
  [[ "$(jq -r '.node' <<<"$before")" == "$(jq -r '.node' <<<"$after")" ]] ||
    die 'PostgreSQL moved away from its node-local worker'
  [[ "$(jq -r '.pvc' <<<"$before")" == "$(jq -r '.pvc' <<<"$after")" &&
    "$(jq -r '.pv' <<<"$before")" == "$(jq -r '.pv' <<<"$after")" ]] ||
    die 'PostgreSQL did not retain its original PVC/PV'

  [[ "$fault_mode" != pod-restart || "$(jq -r '.pod_uid' <<<"$after")" != "$previous_uid" ]] ||
    die 'PostgreSQL Pod identity did not change'
  cleanup_postgres_marker || die 'could not clean up PostgreSQL durable marker'
}

kafka_command() {
  local pod="$1"
  shift
  kns exec "$pod" -c kafka -- "$@"
}

capture_kafka_set() {
  local destination_name="$1"
  local output='[]' ordinal pod_json pod node uid pvc pvc_json pv cluster_id node_id meta item
  local metadata_awk="\$1 == \"cluster.id\" || \$1 == \"node.id\" { print \$1 \"=\" \$2 }"
  for ordinal in 0 1 2; do
    check_deadline
    pod="kafka-$ordinal"
    pod_json="$(kns get pod "$pod" -o json)" || die "could not read Kafka Pod $pod"
    jq -e --arg ordinal "$ordinal" '
      .metadata.name == ("kafka-" + $ordinal) and
      .metadata.labels["apps.kubernetes.io/pod-index"] == $ordinal and
      any(.status.conditions[]?; .type == "Ready" and .status == "True")
    ' <<<"$pod_json" >/dev/null || die "Kafka Pod is not Ready or has the wrong ordinal: $pod"
    node="$(jq -r '.spec.nodeName // empty' <<<"$pod_json")"
    uid="$(jq -r '.metadata.uid // empty' <<<"$pod_json")"
    [[ -n "$uid" && -n "$node" ]] || die "Kafka identity is incomplete: $pod"
    node_slot "$node" >/dev/null || die "Kafka node has no worker slot: $node"
    pvc="$(jq -er '.spec.volumes[] | select(.name == "kafka-data") | .persistentVolumeClaim.claimName' <<<"$pod_json")" ||
      die "Kafka Pod $pod has no kafka-data PVC"
    pvc_json="$(kns get pvc "$pvc" -o json)" || die "could not read Kafka PVC $pvc"
    [[ "$(jq -r '.status.phase' <<<"$pvc_json")" == Bound ]] || die "Kafka PVC is not Bound: $pvc"
    pv="$(jq -r '.spec.volumeName // empty' <<<"$pvc_json")"
    [[ -n "$pv" ]] || die "Kafka PVC has no PV: $pvc"
    assert_pv_node_affinity "$pv" "$node"
    meta="$(kafka_command "$pod" awk -F= "$metadata_awk" /var/lib/kafka/data/meta.properties)" ||
      die "could not read Kafka metadata for $pod"
    cluster_id="$(awk -F= '$1 == "cluster.id" { print $2 }' <<<"$meta")"
    node_id="$(awk -F= '$1 == "node.id" { print $2 }' <<<"$meta")"
    [[ "$cluster_id" == "$RESILIENCE_DEPENDENCY_KAFKA_CLUSTER_ID" && "$node_id" == "$ordinal" ]] ||
      die "Kafka metadata mismatch for $pod"
    item="$(jq -n \
      --arg pod "$pod" --arg pod_uid "$uid" --arg node "$node" \
      --arg pvc "$pvc" --arg pv "$pv" --arg cluster_id "$cluster_id" --argjson node_id "$node_id" \
      '{pod:$pod,pod_uid:$pod_uid,node:$node,pvc:$pvc,pv:$pv,cluster_id:$cluster_id,node_id:$node_id}')"
    output="$(jq --argjson item "$item" '. + [$item]' <<<"$output")"
  done
  jq -e '[.[].node] | unique | length == 3' <<<"$output" >/dev/null ||
    die 'Kafka brokers share a worker'
  printf -v "$destination_name" '%s' "$output"
}

kafka_describe() {
  local pod="$1"
  kafka_command "$pod" /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --describe --topic "$marker_topic"
}

kafka_isr_count() {
  local description="$1" isr
  isr="$(sed -nE 's/.*[[:space:]]Isr:[[:space:]]*([^[:space:]]+).*/\1/p' <<<"$description" | head -n 1)"
  [[ -n "$isr" ]] || return 1
  awk -F, '{ print NF }' <<<"$isr"
}

kafka_marker_count() {
  local pod="$1" output
  output="$(kafka_command "$pod" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 --topic "$marker_topic" --from-beginning \
    --timeout-ms 5000 --property print.key=true --property key.separator='|' 2>/dev/null || true)"
  grep -Fxc "$marker_key|$marker_value" <<<"$output" || true
}

kafka_marker_topic_absent() {
  local pod="$1" topics
  topics="$(kafka_command "$pod" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 --list)" || return 1
  ! grep -Fxq "$marker_topic" <<<"$topics"
}

verify_kafka_unclean_election_disabled() {
  local pod="$1" topic configuration
  for topic in matching.commands matching.events account.lifecycle \
    simplematch-connect-configs simplematch-connect-offsets simplematch-connect-status; do
    check_deadline
    configuration="$(kafka_command "$pod" /opt/kafka/bin/kafka-configs.sh \
      --bootstrap-server kafka:9092 --entity-type topics --entity-name "$topic" \
      --describe --all)" || die "could not read Kafka topic configuration $topic"
    grep -Eq '^[[:space:]]*unclean\.leader\.election\.enable=false([[:space:]]|$)' \
      <<<"$configuration" || die "Kafka topic $topic does not confirm disabled unclean leader election"
  done
}

kafka_target_catch_up() {
  local pod="$1" raw json
  raw="$(kafka_command "$pod" /opt/kafka/bin/kafka-log-dirs.sh \
    --bootstrap-server kafka:9092 --describe --broker-list 1 \
    --topic-list "$marker_topic" 2>/dev/null || true)"
  json="$(sed -n '/^{/,$p' <<<"$raw")"
  jq -e --arg partition "${marker_topic}-0" '
    any(.brokers[]?;
      (.broker | tostring) == "1" and
      any(.logDirs[]?.partitions[]?;
        .partition == $partition and .offsetLag == 0 and .isFuture == false))
  ' <<<"$json" >/dev/null
}

kafka_ready_brokers_excluding() {
  local excluded_node="$1"
  kns get pods -l app.kubernetes.io/name=kafka,app.kubernetes.io/component=broker -o json |
    jq --arg excluded "$excluded_node" '[.items[] | select(.spec.nodeName != $excluded) | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length'
}

create_kafka_marker() {
  local pod="$1" created=false topics topics_after
  topics="$(kafka_command "$pod" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 --list)" ||
    die 'could not list Kafka topics before marker creation'
  if grep -Fxq "$marker_topic" <<<"$topics"; then
    die "run-owned Kafka marker topic already exists: $marker_topic"
  fi
  for _ in $(seq 1 30); do
    check_deadline
    if kafka_command "$pod" /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
      --create --topic "$marker_topic" --partitions 1 --replication-factor 3 \
      --config cleanup.policy=delete --config retention.ms=600000 --config min.insync.replicas=2 \
      --config unclean.leader.election.enable=false >/dev/null 2>&1; then
      created=true
      break
    fi
    topics_after="$(kafka_command "$pod" /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka:9092 --list)" ||
      die 'could not resolve Kafka marker creation outcome'
    if grep -Fxq "$marker_topic" <<<"$topics_after"; then
      die "The Kafka marker topic exists. This run cannot prove ownership: $marker_topic"
    fi
    bounded_sleep 2
  done
  [[ "$created" == true ]] || die "could not create Kafka marker topic $marker_topic"
  marker_topic_created=true
  kafka_marker_pod="$pod"
  printf '%s|%s\n' "$marker_key" "$marker_value" |
    kns exec -i "$pod" -c kafka -- /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:9092 --topic "$marker_topic" \
      --producer-property acks=all --producer-property enable.idempotence=true \
      --property parse.key=true --property key.separator='|' >/dev/null ||
    die 'could not commit Kafka marker record'
  for _ in $(seq 1 30); do
    check_deadline
    [[ "$(kafka_marker_count "$pod")" -ge 1 ]] && return 0
    bounded_sleep 2
  done
  die 'Kafka marker record was not visible before fault injection'
}

delete_kafka_marker() {
  local pod="$1" deleted=false
  for _ in $(seq 1 15); do
    check_deadline
    if kafka_command "$pod" /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
      --delete --if-exists --topic "$marker_topic" >/dev/null 2>&1; then
      if kafka_marker_topic_absent "$pod"; then
        deleted=true
        break
      fi
    fi
    bounded_sleep 1
  done
  [[ "$deleted" == true ]] || die "could not clean up run-owned Kafka topic $marker_topic"
  marker_topic_created=false
}

run_kafka() {
  local before after target_pod target_node marker_count_before marker_count_after
  local isr_before isr_during isr_after available_during
  local target_before target_after previous_uid="" catch_up_complete=false
  wait_for_kafka_set_ready ""
  capture_kafka_set before
  target_pod=kafka-1
  target_before="$(jq -e --arg pod "$target_pod" '.[] | select(.pod == $pod)' <<<"$before")" ||
    die 'Kafka target broker kafka-1 is missing from baseline'
  target_node="$(jq -r '.node' <<<"$target_before")"
  verify_kafka_unclean_election_disabled "$(jq -r '.[0].pod' <<<"$before")"
  create_kafka_marker "$(jq -r '.[0].pod' <<<"$before")"
  marker_count_before="$(kafka_marker_count "$(jq -r '.[0].pod' <<<"$before")")"
  [[ "$marker_count_before" =~ ^[1-9][0-9]*$ ]] || die 'Kafka marker count before fault is invalid'
  isr_before="$(kafka_isr_count "$(kafka_describe "$(jq -r '.[0].pod' <<<"$before")")")" ||
    die 'could not capture Kafka ISR before fault'
  [[ "$isr_before" == 3 ]] || die "Kafka marker topic ISR before fault is $isr_before, expected 3"
  inject_fault "$target_pod" "$target_node"
  isr_during=""
  available_during=""
  while true; do
    check_deadline
    isr_during="$(kafka_isr_count "$(kafka_describe "$(jq -r '.[0].pod' <<<"$before")")" 2>/dev/null || true)"
    available_during="$(kafka_ready_brokers_excluding "$target_node" 2>/dev/null || true)"
    if [[ "$isr_during" == 2 && "$available_during" == 2 ]]; then
      break
    fi
    bounded_sleep 2
  done
  restore_worker
  [[ "$fault_mode" == pod-restart ]] && previous_uid="$(jq -r '.pod_uid' <<<"$target_before")"
  wait_for_kafka_set_ready "$previous_uid"
  capture_kafka_set after
  target_after="$(jq -e --arg pod "$target_pod" '.[] | select(.pod == $pod)' <<<"$after")" ||
    die 'Kafka target broker is missing after recovery'
  jq -n -e --argjson before "$before" --argjson after "$after" '
    ($before | map(del(.pod_uid))) == ($after | map(del(.pod_uid)))
  ' >/dev/null || die 'Kafka broker node, storage or cluster identity changed'
  [[ "$fault_mode" != pod-restart || "$(jq -r '.pod_uid' <<<"$target_after")" != "$previous_uid" ]] ||
    die 'Kafka target Pod identity did not change'
  isr_after="$(kafka_isr_count "$(kafka_describe "$(jq -r '.[0].pod' <<<"$after")")")" ||
    die 'could not capture Kafka ISR after recovery'
  [[ "$isr_after" == 3 ]] || die "Kafka marker topic ISR after recovery is $isr_after, expected 3"
  marker_count_after="$(kafka_marker_count "$(jq -r '.[0].pod' <<<"$after")")"
  [[ "$marker_count_after" =~ ^[1-9][0-9]*$ ]] || die 'Kafka marker record disappeared after recovery'
  for _ in $(seq 1 15); do
    check_deadline
    if kafka_target_catch_up "$(jq -r '.[0].pod' <<<"$after")"; then
      catch_up_complete=true
      break
    fi
    bounded_sleep 2
  done
  [[ "$catch_up_complete" == true ]] || die 'Kafka target broker catch-up was not observed'
  delete_kafka_marker "$(jq -r '.[0].pod' <<<"$after")"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --component) component="${2:?--component requires a value}"; shift 2 ;;
    --namespace) namespace="${2:?--namespace requires a value}"; shift 2 ;;
    --context) context="${2:?--context requires a value}"; context_explicit=true; shift 2 ;;
    --cluster) cluster_name="${2:?--cluster requires a value}"; shift 2 ;;
    --namespace-run-id) namespace_run_id="${2:?--namespace-run-id requires a value}"; shift 2 ;;
    --fault-mode) fault_mode="${2:?--fault-mode requires worker-stop or pod-restart}"; shift 2 ;;
    --deadline-seconds) deadline_seconds="${2:?--deadline-seconds requires a positive integer}"; shift 2 ;;
    --evidence-dir) evidence_dir="${2:?--evidence-dir requires a path}"; shift 2 ;;
    --dry-run) dry_run=true; shift ;;
    --help|-h) usage; exit 0 ;;
    *) usage >&2; die "unknown option: $1" ;;
  esac
done

case "$component" in
  postgresql|kafka) ;;
  *) usage >&2; die 'component must be postgresql or kafka' ;;
esac
case "$fault_mode" in
  worker-stop|pod-restart) ;;
  *) die 'fault mode must be worker-stop or pod-restart' ;;
esac
[[ "$deadline_seconds" =~ ^[1-9][0-9]*$ && "$deadline_seconds" -le 300 ]] ||
  die 'deadline-seconds must be a positive integer no greater than 300'
[[ -n "$namespace" ]] || die '--namespace is required'
[[ "$namespace" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] || die 'namespace is not a valid Kubernetes name'
if [[ "$dry_run" == false && -z "$namespace_run_id" ]]; then
  die '--namespace-run-id is required for fault injection'
fi
evidence_dir="${evidence_dir:-$repo_root/out/resilience/dependencies-$run_id}"

if [[ "$context_explicit" == false ]]; then
  context="kind-$cluster_name"
fi

if [[ "$dry_run" == true ]]; then
  printf 'DRY RUN: component=%s cluster=%s context=%s namespace=%s fault=%s deadline=%ss\n' \
    "$component" "$cluster_name" "$context" "$namespace" "$fault_mode" "$deadline_seconds"
  printf '%s\n' 'DRY RUN: The command would make sure Docker, context, topology, and namespace ownership are valid. It would capture identity and write a marker. It would inject one bounded fault and restore the system. It would inspect evidence and remove only run-owned marker state.'
  exit 0
fi

trap emergency_cleanup EXIT
prepare_evidence_dir
require_tools
validate_cluster_preflight
validate_namespace
deadline_at_seconds=$((SECONDS + deadline_seconds))

case "$component" in
  postgresql) run_postgresql ;;
  kafka) run_kafka ;;
esac

printf 'Dependency resilience diagnostic passed: %s/%s\n' "$component" "$fault_mode"
