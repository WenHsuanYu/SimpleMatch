#!/usr/bin/env bash

flyway_service_exists() {
  case "$1" in
    account-service|persistence|query-service|quickfix-gateway|risk-service|unified-market-data)
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

flyway_service_migration_dir() {
  case "$1" in
    account-service|persistence|query-service|quickfix-gateway|risk-service|unified-market-data)
      printf '%s\n' "services/$1/src/main/resources/db/migration/$1"
      ;;
    *)
      return 1
      ;;
  esac
}
