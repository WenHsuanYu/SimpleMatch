#!/usr/bin/env bash
set -euo pipefail

binary="${1:?usage: test-matching-startup.sh MATCHING_BINARY ARTIFACT_FIXTURES}"
fixtures="${2:?artifact fixtures required}"
test_dir="$(mktemp -d /tmp/simplematch-matching-startup.XXXXXX)"
artifact_pid=
case_log=
cleanup() {
  local result=$?
  if [[ -n "$artifact_pid" ]]; then
    wait "$artifact_pid" || true
  fi
  if ((result != 0)) && [[ -f "$case_log" ]]; then
    cat "$case_log" >&2
  fi
  rm -rf -- "$test_dir"
}
trap cleanup EXIT

python3 - "$fixtures/market_reference.json" "$test_dir/market_reference.json" "$test_dir/market_reference.sha256" <<'PY'
import hashlib
import json
from pathlib import Path
import sys

artifact = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
artifact["routingPolicy"]["partitionCount"] = 5
artifact["routingPolicy"]["maximumInstrumentsPerPartition"] = 400
payload = (json.dumps(artifact, separators=(",", ":"), ensure_ascii=False) + "\n").encode()
Path(sys.argv[2]).write_bytes(payload)
Path(sys.argv[3]).write_text(hashlib.sha256(payload).hexdigest() + "\n", encoding="ascii")
PY

# Partition 4 is valid for Local but has no instrument in the generated fixture.
# Even a broken static-mode guard cannot reach a Kafka constructor.
run_startup() {
  local directory="$1"
  shift
  timeout --kill-after=1s 8s env -i ASAN_OPTIONS="${ASAN_OPTIONS:-}" UBSAN_OPTIONS="${UBSAN_OPTIONS:-}" \
    MATCHING_TOPOLOGY_PROFILE=LOCAL_5_400 MATCHING_ENVIRONMENT=local \
    MATCHING_KAFKA_BROKERS=127.0.0.1:1 \
    MATCHING_ARTIFACT_PATH="$test_dir/market_reference.json" \
    MATCHING_ARTIFACT_CHECKSUM_PATH="$test_dir/market_reference.sha256" \
    MATCHING_TRADING_DAY=2026-08-11 MATCHING_TRADING_SESSION_ID=2026-08-11-regular \
    MATCHING_MATCHING_IMAGE_DIGEST=sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa \
    MATCHING_PARTITION_ID=4 MATCHING_POD_NAME=matching-test MATCHING_POD_UID=fixture \
    MATCHING_LEASE_MODE=static MATCHING_STATIC_OWNERSHIP_CONFIRMED=true \
    MATCHING_STATUS_PATH="$directory/status/state" MATCHING_METRICS_PATH="$directory/metrics/state" \
    "$@" "$binary"
}

expect_error() {
  local result=0
  "$@" || result=$?
  if [[ "$result" != 2 ]]; then
    echo "Expected startup error exit 2, got $result" >&2
    exit 1
  fi
}

case_log="$test_dir/static.log"
expect_error run_startup "$test_dir/static" KUBERNETES_SERVICE_HOST= >"$case_log" 2>&1
grep -Fq 'static ownership requires non-production externally certified exclusivity' "$case_log"
grep -Fxq FAILED "$test_dir/static/status/state"

# The primary artifact rejection must survive either reporter failing. Each
# process owns fresh outputs. The checksum FIFO is a bounded handshake after
# both STARTING writes, before artifact validation (no sleeps or ready guessing).
check_artifact_failure() {
  local blocked="$1"
  local directory="$test_dir/$blocked-failure"
  mkdir -p "$directory"
  mkfifo "$directory/checksum"
  case_log="$directory/log"
  run_startup "$directory" MATCHING_ARTIFACT_CHECKSUM_PATH="$directory/checksum" >"$case_log" 2>&1 &
  artifact_pid=$!
  timeout --kill-after=1s 8s bash -euc '
    exec 3>"$1/checksum"
    grep -Fxq STARTING "$1/status/state"
    grep -Fq "\"runtime_state\":\"STARTING\"" "$1/metrics/state"
    mv "$1/$2" "$1/starting"
    touch "$1/$2"
    printf "bad-checksum\n" >&3
  ' bash "$directory" "$blocked"
  expect_error wait "$artifact_pid"
  artifact_pid=
  grep -Fq 'Matching runtime terminated: Matching artifact rejected:' "$case_log"
  grep -Fq "Matching FAILED $blocked reporting failed:" "$case_log"
  if [[ "$blocked" == metrics ]]; then
    grep -Fxq FAILED "$directory/status/state"
  else
    grep -Fq '"runtime_state":"FAILED"' "$directory/metrics/state"
  fi
}

check_artifact_failure metrics
check_artifact_failure status

# Probes require only their own files, not ownership or broker configuration.
printf 'READY\n' >"$test_dir/status"
timeout --kill-after=1s 8s env -i ASAN_OPTIONS="${ASAN_OPTIONS:-}" UBSAN_OPTIONS="${UBSAN_OPTIONS:-}" \
  MATCHING_STATUS_PATH="$test_dir/status" "$binary" readiness

echo 'Matching startup preserves static fencing, failure reports and probe isolation.'
