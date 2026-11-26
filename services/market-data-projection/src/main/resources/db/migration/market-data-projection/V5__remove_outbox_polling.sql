DROP INDEX market_data_projection.market_data_events_outbox_pending_idx;

ALTER TABLE market_data_projection.market_data_events_outbox
    DROP CONSTRAINT market_data_events_outbox_publication_time,
    DROP COLUMN published_at_unix_ms;
