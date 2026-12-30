#!/usr/bin/env bash
set -euo pipefail

binary="${1:?usage: test-matching-liveness-probe.sh MATCHING_BINARY}"
test_dir="$(mktemp -d /tmp/simplematch-matching-probe.XXXXXX)"
trap 'rm -rf "$test_dir"' EXIT

status_path="$test_dir/runtime-status"
metrics_path="$test_dir/runtime-metrics.json"

boot_millis() {
  awk '{printf "%.0f\n", $1 * 1000}' /proc/uptime
}

assert_liveness() {
  local case_name="$1" expected="$2" actual=0
  MATCHING_STATUS_PATH="$status_path" MATCHING_METRICS_PATH="$metrics_path" \
    "$binary" liveness || actual=$?
  if [[ "$actual" -ne "$expected" ]]; then
    printf '%s: expected liveness exit %s, got %s\n' "$case_name" "$expected" "$actual" >&2
    printf 'status=%s metrics=%s observed_at_boottime_ms=%s\n' \
      "$(<"$status_path")" "$(<"$metrics_path")" "$(boot_millis)" >&2
    exit 1
  fi
}

printf 'READY\n' >"$status_path"
now="$(date +%s%3N)"
printf '{"runtime_state":"READY","updated_at_epoch_ms":%s,"updated_at_boottime_ms":%s}\n' "$now" "$(boot_millis)" >"$metrics_path"

# A stable READY state may have an old state file; the metrics file is the
# heartbeat from the owner's original sample, not the writer's file mtime.
touch -d '2 minutes ago' "$status_path"
assert_liveness 'fresh heartbeat with old READY status' 0

printf '{"runtime_state":"READY","updated_at_epoch_ms":%s,"updated_at_boottime_ms":%s}\n' "$((now + 120000))" "$(boot_millis)" >"$metrics_path"
assert_liveness 'fresh heartbeat after wall-clock rollback' 0

boot="$(boot_millis)"
printf '{"runtime_state":"READY","updated_at_epoch_ms":%s,"updated_at_boottime_ms":%s}\n' "$now" "$((boot - 120000))" >"$metrics_path"
touch "$metrics_path"
assert_liveness 'stale heartbeat' 1

printf '{"runtime_state":"READY","updated_at_epoch_ms":%s,"updated_at_boottime_ms":%s}\n' "$now" "$((boot + 120000))" >"$metrics_path"
assert_liveness 'future heartbeat' 1

printf '{"runtime_state":"READY","updated_at_epoch_ms":%s}\n' "$now" >"$metrics_path"
assert_liveness 'missing heartbeat timestamp' 1

printf '{"runtime_state":"READY","updated_at_epoch_ms":%s,"updated_at_boottime_ms":18446744073709551615}\n' "$now" >"$metrics_path"
assert_liveness 'out-of-range heartbeat timestamp' 1

printf 'FAILED\n' >"$status_path"
now="$(date +%s%3N)"
printf '{"runtime_state":"READY","updated_at_epoch_ms":%s,"updated_at_boottime_ms":%s}\n' "$now" "$(boot_millis)" >"$metrics_path"
assert_liveness 'terminal status with fresh heartbeat' 1

echo 'Matching liveness probe checks the metrics heartbeat.'
