ALTER TABLE account_service.matching_event_consumer_progress
    ADD COLUMN source_topic_id VARCHAR(36),
    ADD COLUMN last_event_id BYTEA;

ALTER TABLE account_service.matching_event_consumer_progress
    DROP CONSTRAINT ck_account_matching_event_progress_offset;

ALTER TABLE account_service.matching_event_consumer_progress
    ADD CONSTRAINT ck_account_matching_event_progress_offset
        CHECK (last_processed_offset >= 0
            OR (last_processed_offset = -1 AND source_topic_id IS NOT NULL));

ALTER TABLE account_service.matching_event_consumer_progress
    ADD CONSTRAINT ck_account_matching_event_source_topic_id
        CHECK (source_topic_id IS NULL OR LENGTH(TRIM(source_topic_id)) > 0),
    ADD CONSTRAINT ck_account_matching_event_progress_identity
        CHECK ((source_topic_id IS NULL OR last_processed_offset = -1)
            AND last_event_id IS NULL
            OR (source_topic_id IS NOT NULL AND last_processed_offset >= 0
                AND last_event_id IS NOT NULL AND OCTET_LENGTH(last_event_id) = 32));
