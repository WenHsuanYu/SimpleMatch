REVOKE ALL ON ALL TABLES IN SCHEMA persistence FROM PUBLIC, persistence_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA persistence FROM PUBLIC, persistence_runtime;
GRANT SELECT, INSERT ON persistence.matching_event_inbox, persistence.trades,
    persistence.order_fills TO persistence_runtime;
GRANT SELECT, INSERT, UPDATE ON persistence.matching_order_projections,
    persistence.matching_consumer_progress,
    persistence.matching_consumer_quarantines TO persistence_runtime;
