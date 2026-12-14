ALTER TABLE query_service.projection_checkpoint
    ADD COLUMN source_topic_id VARCHAR(36),
    ADD COLUMN last_event_id VARCHAR(128);

ALTER TABLE query_service.projection_checkpoint
    DROP CONSTRAINT projection_checkpoint_last_processed_offset_check;

ALTER TABLE query_service.projection_checkpoint
    ADD CONSTRAINT projection_checkpoint_last_processed_offset_check
        CHECK (last_processed_offset >= -1);

ALTER TABLE query_service.projection_checkpoint
    ADD CONSTRAINT ck_query_matching_topic_id
        CHECK (source_topic_id IS NULL OR (
            source_topic = 'matching.events' AND LENGTH(TRIM(source_topic_id)) > 0
            AND ((last_processed_offset = -1 AND last_event_id IS NULL)
                OR (last_processed_offset >= 0 AND last_event_id IS NOT NULL
                    AND last_event_id ~ '^[0-9a-f]{64}$'))
        )),
    ADD CONSTRAINT ck_query_matching_partition
        CHECK (source_topic <> 'matching.events' OR partition_id < 5);
