-- V1 only admitted five owners. Preserve every existing pin and checkpoint.
ALTER TABLE market_data.market_data_generation
    ADD COLUMN partition_count INTEGER NOT NULL DEFAULT 5 CHECK (partition_count IN (5, 15));
ALTER TABLE market_data.market_data_generation ALTER COLUMN partition_count DROP DEFAULT;

ALTER TABLE market_data.market_data_partition_progress
    DROP CONSTRAINT market_data_partition_progress_partition_id_check,
    ADD CHECK (partition_id BETWEEN 0 AND 14);
ALTER TABLE market_data.market_data_source_inbox
    DROP CONSTRAINT market_data_source_inbox_partition_id_check,
    ADD CHECK (partition_id BETWEEN 0 AND 14);
ALTER TABLE market_data.market_data_instrument_latest
    DROP CONSTRAINT market_data_instrument_latest_source_partition_id_check,
    ADD CHECK (source_partition_id BETWEEN 0 AND 14);
