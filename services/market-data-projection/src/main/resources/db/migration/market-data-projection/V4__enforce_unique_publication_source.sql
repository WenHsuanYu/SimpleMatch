ALTER TABLE market_data_projection.market_data_events_outbox
    ADD CONSTRAINT market_data_events_outbox_source_event_unique UNIQUE (source_matching_event_id);

ALTER TABLE market_data_projection.market_data_events_outbox
    ADD COLUMN source_payload_sha256 BYTEA NOT NULL,
    ADD CONSTRAINT market_data_events_outbox_source_payload_sha256
        CHECK (OCTET_LENGTH(source_payload_sha256) = 32);
