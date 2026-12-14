-- The Runtime can append Outbox events, never rewrite them.
REVOKE ALL ON ALL TABLES IN SCHEMA risk_service FROM PUBLIC, risk_service_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA risk_service FROM PUBLIC, risk_service_runtime;
GRANT SELECT, INSERT ON risk_service.outbox,
    risk_service.cdc_delivery_observation,
    risk_service.local_resilience_marker TO risk_service_runtime;
GRANT SELECT, INSERT, UPDATE ON risk_service.admission_journal TO risk_service_runtime;
GRANT SELECT, UPDATE ON risk_service.cdc_delivery_lag TO risk_service_runtime;
GRANT EXECUTE ON FUNCTION risk_service.cdc_outbox_envelope_sha256(risk_service.outbox)
    TO risk_service_runtime;
