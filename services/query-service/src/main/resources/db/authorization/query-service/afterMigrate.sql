REVOKE ALL ON ALL TABLES IN SCHEMA query_service FROM PUBLIC, query_service_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA query_service FROM PUBLIC, query_service_runtime;
GRANT SELECT, INSERT, DELETE ON query_service.projection_inbox TO query_service_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON query_service.projection_checkpoint,
    query_service.order_read_model, query_service.execution_read_model,
    query_service.account_summary_read_model,
    query_service.active_market_reference TO query_service_runtime;
