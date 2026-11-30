-- The first acknowledged CDC observation must retain evidence independent of
-- later changes to the source Outbox row. The event_id, topic and actual Kafka
-- partition remain separately persisted in the observation table.
CREATE FUNCTION risk_service.cdc_outbox_envelope_sha256(risk_service.outbox)
RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT
AS $$
    SELECT sha256(
        int8send(($1).id)
        || uuid_send(($1).event_id)
        || int4send(octet_length(convert_to(($1).topic, 'UTF8')))
        || convert_to(($1).topic, 'UTF8')
        || int4send(octet_length(convert_to(($1).message_key, 'UTF8')))
        || convert_to(($1).message_key, 'UTF8')
        || int4send(COALESCE(($1).kafka_partition_id, -1))
        || int4send(octet_length(($1).payload))
        || ($1).payload
        || int4send(octet_length(convert_to(($1).payload_type, 'UTF8')))
        || convert_to(($1).payload_type, 'UTF8')
        || int4send(octet_length(convert_to(($1).headers_json, 'UTF8')))
        || convert_to(($1).headers_json, 'UTF8')
        || int4send(octet_length(convert_to(($1).aggregate_type, 'UTF8')))
        || convert_to(($1).aggregate_type, 'UTF8')
        || int4send(octet_length(convert_to(($1).aggregate_id, 'UTF8')))
        || convert_to(($1).aggregate_id, 'UTF8')
        || int8send(($1).created_at_unix_ms)
        || timestamp_send(($1).created_at)
    )
$$;

ALTER TABLE risk_service.cdc_delivery_observation
    ADD COLUMN envelope_sha256 BYTEA;

-- Existing rows predate this guarantee. The best recoverable migration baseline
-- is their current referenced Outbox row. Past mutations cannot be reconstructed.
UPDATE risk_service.cdc_delivery_observation d
SET envelope_sha256 = risk_service.cdc_outbox_envelope_sha256(o)
FROM risk_service.outbox o
WHERE o.event_id = d.event_id;

ALTER TABLE risk_service.cdc_delivery_observation
    ALTER COLUMN envelope_sha256 SET NOT NULL;

ALTER TABLE risk_service.cdc_delivery_observation
    ADD CONSTRAINT ck_cdc_delivery_observation_envelope_sha256
        CHECK (octet_length(envelope_sha256) = 32);

-- Preserve the first observation as immutable evidence for ordinary runtime
-- DML. This trigger is installed after the historical fingerprint backfill.
CREATE FUNCTION risk_service.reject_cdc_observation_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'CDC delivery observation is append-only'
        USING ERRCODE = '23514';
END
$$;

CREATE TRIGGER reject_cdc_observation_update_or_delete
    BEFORE UPDATE OR DELETE ON risk_service.cdc_delivery_observation
    FOR EACH ROW EXECUTE FUNCTION risk_service.reject_cdc_observation_mutation();

CREATE TRIGGER reject_cdc_observation_truncate
    BEFORE TRUNCATE ON risk_service.cdc_delivery_observation
    FOR EACH STATEMENT EXECUTE FUNCTION risk_service.reject_cdc_observation_mutation();
