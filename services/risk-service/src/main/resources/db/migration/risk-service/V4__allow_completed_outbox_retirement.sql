-- Allow restricted schema-owner/maintenance retirement of completed-session
-- risk_service.outbox rows during authorized daily rotation (#382) while keeping
-- risk_service.cdc_delivery_observation strictly permanent and append-only, and
-- keeping risk_service_runtime strictly append-only (SELECT, INSERT only).
ALTER TABLE risk_service.cdc_delivery_observation
    DROP CONSTRAINT fk_cdc_delivery_observation_outbox;
