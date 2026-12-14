REVOKE ALL ON ALL TABLES IN SCHEMA account_service FROM PUBLIC, account_service_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA account_service FROM PUBLIC, account_service_runtime;
GRANT SELECT, INSERT, UPDATE ON account_service.account_limits,
    account_service.account_positions, account_service.account_reservations,
    account_service.reservation_request_locks, account_service.consumer_quarantines,
    account_service.matching_event_consumer_progress,
    account_service.matching_event_consumer_quarantines TO account_service_runtime;
GRANT SELECT, INSERT ON account_service.outbox,
    account_service.matching_event_inbox TO account_service_runtime;
GRANT INSERT ON account_service.inbox TO account_service_runtime;
