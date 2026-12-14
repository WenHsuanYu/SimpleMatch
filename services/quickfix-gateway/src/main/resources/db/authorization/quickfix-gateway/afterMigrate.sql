REVOKE ALL ON ALL TABLES IN SCHEMA quickfix_gateway FROM PUBLIC, quickfix_gateway_runtime;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA quickfix_gateway FROM PUBLIC, quickfix_gateway_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA quickfix_gateway FROM PUBLIC, quickfix_gateway_runtime;
GRANT SELECT, INSERT ON quickfix_gateway.matching_event_inbox TO quickfix_gateway_runtime;
GRANT SELECT, INSERT, UPDATE ON quickfix_gateway.fix_delivery_intents,
    quickfix_gateway.matching_consumer_progress,
    quickfix_gateway.matching_consumer_quarantines TO quickfix_gateway_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON quickfix_gateway.sessions,
    quickfix_gateway.messages TO quickfix_gateway_runtime;
GRANT INSERT ON quickfix_gateway.gateway_operation_audit, quickfix_gateway.event_log,
    quickfix_gateway.messages_log TO quickfix_gateway_runtime;
GRANT USAGE ON SEQUENCE quickfix_gateway.event_log_sequence,
    quickfix_gateway.messages_log_sequence TO quickfix_gateway_runtime;
