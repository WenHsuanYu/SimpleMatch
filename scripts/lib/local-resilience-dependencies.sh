#!/usr/bin/env bash

# Adapter for the Java dependency recovery verifier.
# The collector retains live operations.

set -euo pipefail

resilience_dependency_valid_component() {
  case "$1" in
    postgresql|kafka) return 0 ;;
    *) return 1 ;;
  esac
}

resilience_dependency_report_is_passed() {
  resilience_verify_evidence dependency "$1" "$2" >/dev/null
}
