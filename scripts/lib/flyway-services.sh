#!/usr/bin/env bash

flyway_known_services() {
  printf '%s\n' \
    'account-service' \
    'market-data-projection' \
    'marketdata-streamer' \
    'persistence' \
    'query-service' \
    'quickfix-gateway' \
    'risk-service' \
    'unified-market-data'
}

flyway_service_exists() {
  case "$1" in
    account-service|market-data-projection|marketdata-streamer|persistence|query-service|quickfix-gateway|risk-service|unified-market-data)
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

flyway_service_project_path() {
  case "$1" in
    account-service)
      printf '%s\n' ':services:account-service'
      ;;
    market-data-projection)
      printf '%s\n' ':services:market-data-projection'
      ;;
    marketdata-streamer)
      printf '%s\n' ':services:marketdata-streamer'
      ;;
    persistence)
      printf '%s\n' ':services:persistence'
      ;;
    query-service)
      printf '%s\n' ':services:query-service'
      ;;
    quickfix-gateway)
      printf '%s\n' ':services:quickfix-gateway'
      ;;
    risk-service)
      printf '%s\n' ':services:risk-service'
      ;;
    unified-market-data)
      printf '%s\n' ':services:unified-market-data'
      ;;
    *)
      return 1
      ;;
  esac
}

flyway_service_task_prefix() {
  case "$1" in
    account-service)
      printf '%s\n' 'accountService'
      ;;
    market-data-projection)
      printf '%s\n' 'marketDataProjection'
      ;;
    marketdata-streamer)
      printf '%s\n' 'marketdataStreamer'
      ;;
    persistence)
      printf '%s\n' 'persistence'
      ;;
    query-service)
      printf '%s\n' 'queryService'
      ;;
    quickfix-gateway)
      printf '%s\n' 'quickFixGateway'
      ;;
    risk-service)
      printf '%s\n' 'riskService'
      ;;
    unified-market-data)
      printf '%s\n' 'unifiedMarketData'
      ;;
    *)
      return 1
      ;;
  esac
}

flyway_service_env_prefix() {
  case "$1" in
    account-service)
      printf '%s\n' 'ACCOUNT_SERVICE'
      ;;
    market-data-projection)
      printf '%s\n' 'MARKET_DATA_PROJECTION'
      ;;
    marketdata-streamer)
      printf '%s\n' 'MARKETDATA_STREAMER'
      ;;
    persistence)
      printf '%s\n' 'PERSISTENCE'
      ;;
    query-service)
      printf '%s\n' 'QUERY_SERVICE'
      ;;
    quickfix-gateway)
      printf '%s\n' 'QUICKFIX_GATEWAY'
      ;;
    risk-service)
      printf '%s\n' 'RISK_SERVICE'
      ;;
    unified-market-data)
      printf '%s\n' 'UNIFIED_MARKET_DATA'
      ;;
    *)
      return 1
      ;;
  esac
}

flyway_service_schema() {
  case "$1" in
    account-service)
      printf '%s\n' 'account_service'
      ;;
    market-data-projection)
      printf '%s\n' 'market_data_projection'
      ;;
    marketdata-streamer)
      printf '%s\n' 'marketdata_streamer'
      ;;
    persistence)
      printf '%s\n' 'persistence'
      ;;
    query-service)
      printf '%s\n' 'query_service'
      ;;
    quickfix-gateway)
      printf '%s\n' 'quickfix_gateway'
      ;;
    risk-service)
      printf '%s\n' 'risk_service'
      ;;
    unified-market-data)
      printf '%s\n' 'unified_market_data'
      ;;
    *)
      return 1
      ;;
  esac
}

flyway_service_migration_dir() {
  case "$1" in
    account-service|market-data-projection|marketdata-streamer|persistence|query-service|quickfix-gateway|risk-service|unified-market-data)
      printf '%s\n' "services/$1/src/main/resources/db/migration/$1"
      ;;
    *)
      return 1
      ;;
  esac
}

flyway_service_smoke_tables() {
  case "$1" in
    account-service)
      printf '%s\n' account_limits account_positions account_reservations
      ;;
    market-data-projection)
      printf '%s\n' matching_event_inbox instrument_market_data market_data_events_outbox
      ;;
    marketdata-streamer)
      printf '%s\n' accepted_market_data_snapshot snapshot_identity_fingerprint
      ;;
    persistence)
      printf '%s\n' trades order_fills matching_order_projections matching_event_inbox
      ;;
    query-service)
      printf '%s\n' order_read_model execution_read_model account_summary_read_model active_market_reference
      ;;
    quickfix-gateway)
      printf '%s\n' matching_event_inbox fix_delivery_intents gateway_operation_audit
      ;;
    risk-service)
      printf '%s\n' admission_journal outbox local_resilience_marker
      ;;
    unified-market-data)
      printf '%s\n' unified_generation unified_partition_progress unified_source_inbox unified_order_book_entries unified_instrument_latest
      ;;
    *)
      return 1
      ;;
  esac
}
