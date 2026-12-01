CREATE TABLE risk_service.sample_event (id BIGINT PRIMARY KEY, payload TEXT NOT NULL);
REVOKE USAGE ON SCHEMA risk_service FROM risk_service_runtime;
