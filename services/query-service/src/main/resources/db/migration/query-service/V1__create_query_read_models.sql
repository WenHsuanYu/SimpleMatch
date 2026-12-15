CREATE TABLE query_service.projection_inbox
(
    event_id             VARCHAR(128) PRIMARY KEY,
    source_topic         VARCHAR(128) NOT NULL,
    payload_sha256       BYTEA        NOT NULL,
    partition_id         INTEGER      NOT NULL CHECK (partition_id >= 0),
    offset_value         BIGINT       NOT NULL CHECK (offset_value >= 0),
    received_at_unix_ms  BIGINT       NOT NULL CHECK (received_at_unix_ms >= 0),
    CONSTRAINT projection_inbox_position_unique UNIQUE (source_topic, partition_id, offset_value),
    CONSTRAINT projection_inbox_sha256_length CHECK (OCTET_LENGTH(payload_sha256) = 32)
);

CREATE TABLE query_service.projection_checkpoint
(
    source_topic          VARCHAR(128) NOT NULL,
    partition_id          INTEGER      NOT NULL CHECK (partition_id >= 0),
    last_processed_offset BIGINT       NOT NULL,
    recovery_state        VARCHAR(24)  NOT NULL,
    updated_at_unix_ms    BIGINT       NOT NULL CHECK (updated_at_unix_ms >= 0),
    source_topic_id       VARCHAR(36),
    last_event_id         VARCHAR(128),
    CONSTRAINT projection_checkpoint_recovery_state CHECK (
        CASE recovery_state WHEN 'READY' THEN TRUE WHEN 'GAP_DETECTED' THEN TRUE ELSE FALSE END
    ),
    PRIMARY KEY (source_topic, partition_id),
    CONSTRAINT projection_checkpoint_last_processed_offset_check
        CHECK (last_processed_offset >= -1),
    CONSTRAINT ck_query_matching_topic_id
        CHECK (source_topic_id IS NULL OR (
            source_topic = 'matching.events' AND LENGTH(TRIM(source_topic_id)) > 0
            AND ((last_processed_offset = -1 AND last_event_id IS NULL)
                OR (last_processed_offset >= 0 AND last_event_id IS NOT NULL
                    AND last_event_id ~ '^[0-9a-f]{64}$'))
        )),
    CONSTRAINT ck_query_matching_partition
        CHECK (source_topic <> 'matching.events' OR partition_id < 5)
);

CREATE TABLE query_service.order_read_model
(
    order_id              UUID        PRIMARY KEY,
    account_id            UUID        NOT NULL,
    venue_mic             VARCHAR(4)  NOT NULL,
    symbol                VARCHAR(12) NOT NULL,
    side                  VARCHAR(16) NOT NULL,
    state                 VARCHAR(32) NOT NULL,
    leaves_quantity_shares BIGINT     NOT NULL CHECK (leaves_quantity_shares >= 0),
    last_event_id         VARCHAR(128) NOT NULL,
    source_partition_id   INTEGER     NOT NULL,
    source_offset_value   BIGINT      NOT NULL,
    updated_at_unix_ms    BIGINT      NOT NULL CHECK (updated_at_unix_ms >= 0),
    CONSTRAINT order_read_model_side CHECK (
        CASE side WHEN 'SIDE_BUY' THEN TRUE WHEN 'SIDE_SELL' THEN TRUE ELSE FALSE END
    ),
    CONSTRAINT order_read_model_state CHECK (
        CASE state
            WHEN 'RESTING' THEN TRUE WHEN 'PARTIALLY_FILLED' THEN TRUE
            WHEN 'FILLED' THEN TRUE WHEN 'CANCELED' THEN TRUE WHEN 'EXPIRED' THEN TRUE
            ELSE FALSE
        END
    ),
    CONSTRAINT order_read_model_instrument CHECK (
        CASE venue_mic WHEN 'XTAI' THEN TRUE WHEN 'ROCO' THEN TRUE ELSE FALSE END
            AND symbol ~ '^[A-Z0-9]{1,12}$'
    ),
    CONSTRAINT order_read_model_source_position CHECK (
        source_partition_id >= 0 AND source_offset_value >= 0
    )
);

CREATE INDEX order_read_model_account_idx
    ON query_service.order_read_model (account_id, updated_at_unix_ms);

CREATE TABLE query_service.execution_read_model
(
    execution_id             UUID         PRIMARY KEY,
    order_id                 UUID         NOT NULL,
    account_id               UUID         NOT NULL,
    venue_mic                VARCHAR(4)   NOT NULL,
    symbol                   VARCHAR(12)  NOT NULL,
    side                     VARCHAR(16)  NOT NULL,
    fill_quantity_shares     BIGINT       NOT NULL CHECK (fill_quantity_shares > 0),
    fill_price_units         BIGINT       NOT NULL CHECK (fill_price_units > 0),
    cumulative_quantity_shares BIGINT     NOT NULL CHECK (cumulative_quantity_shares >= 0),
    leaves_quantity_shares   BIGINT       NOT NULL CHECK (leaves_quantity_shares >= 0),
    average_price_units      BIGINT       NOT NULL CHECK (average_price_units > 0),
    source_event_id          VARCHAR(128) NOT NULL,
    source_partition_id      INTEGER      NOT NULL,
    source_offset_value      BIGINT       NOT NULL,
    executed_at_unix_ms      BIGINT       NOT NULL CHECK (executed_at_unix_ms >= 0),
    CONSTRAINT execution_read_model_side CHECK (
        CASE side WHEN 'SIDE_BUY' THEN TRUE WHEN 'SIDE_SELL' THEN TRUE ELSE FALSE END
    ),
    CONSTRAINT execution_read_model_instrument CHECK (
        CASE venue_mic WHEN 'XTAI' THEN TRUE WHEN 'ROCO' THEN TRUE ELSE FALSE END
            AND symbol ~ '^[A-Z0-9]{1,12}$'
    ),
    CONSTRAINT execution_read_model_source_position CHECK (
        source_partition_id >= 0 AND source_offset_value >= 0
    ),
    CONSTRAINT execution_read_model_cumulative_quantity CHECK (
        cumulative_quantity_shares >= fill_quantity_shares
    )
);

CREATE INDEX execution_read_model_order_idx
    ON query_service.execution_read_model (order_id, executed_at_unix_ms, execution_id);

CREATE TABLE query_service.account_summary_read_model
(
    account_id                UUID         PRIMARY KEY,
    lifecycle_state           VARCHAR(32) NOT NULL,
    reserved_notional_units   BIGINT       NOT NULL,
    reserved_quantity_shares  BIGINT       NOT NULL CHECK (reserved_quantity_shares >= 0),
    reason_code               VARCHAR(255) NOT NULL,
    reason_detail             TEXT         NOT NULL,
    source_event_id           VARCHAR(128) NOT NULL,
    updated_at_unix_ms        BIGINT       NOT NULL CHECK (updated_at_unix_ms >= 0),
    CONSTRAINT account_summary_read_model_lifecycle_state CHECK (
        CASE lifecycle_state
            WHEN 'ACCOUNT_LIFECYCLE_STATE_RESERVED' THEN TRUE
            WHEN 'ACCOUNT_LIFECYCLE_STATE_REJECTED' THEN TRUE
            WHEN 'ACCOUNT_LIFECYCLE_STATE_RELEASED' THEN TRUE
            WHEN 'ACCOUNT_LIFECYCLE_STATE_FILLED' THEN TRUE
            ELSE FALSE
        END
    ),
    CONSTRAINT account_summary_read_model_reserved_notional CHECK (reserved_notional_units >= 0)
);

CREATE TABLE query_service.active_market_reference
(
    trading_day               DATE         NOT NULL,
    artifact_id               VARCHAR(128) NOT NULL,
    venue_mic                 VARCHAR(4)   NOT NULL,
    symbol                    VARCHAR(12)  NOT NULL,
    market_rule_id            VARCHAR(128) NOT NULL,
    reference_price_units     BIGINT       NOT NULL,
    lower_price_limit_units   BIGINT       NOT NULL,
    upper_price_limit_units   BIGINT       NOT NULL,
    routing_partition         INTEGER      NOT NULL,
    updated_at_unix_ms        BIGINT       NOT NULL CHECK (updated_at_unix_ms >= 0),
    PRIMARY KEY (trading_day, venue_mic, symbol),
    CONSTRAINT active_market_reference_instrument CHECK (
        CASE venue_mic WHEN 'XTAI' THEN TRUE WHEN 'ROCO' THEN TRUE ELSE FALSE END
            AND symbol ~ '^[A-Z0-9]{1,12}$'
    ),
    CONSTRAINT active_market_reference_symbol_unique UNIQUE (trading_day, symbol),
    CONSTRAINT active_market_reference_market_rule CHECK (market_rule_id ~ '\S'),
    CONSTRAINT active_market_reference_price_band CHECK (
        reference_price_units > 0
            AND lower_price_limit_units > 0
            AND upper_price_limit_units > 0
            AND lower_price_limit_units < reference_price_units
            AND reference_price_units < upper_price_limit_units
    ),
    CONSTRAINT active_market_reference_routing_partition CHECK (
        routing_partition BETWEEN 0 AND 4
    )
);

CREATE INDEX active_market_reference_artifact_idx
    ON query_service.active_market_reference (trading_day, artifact_id);

REVOKE ALL ON ALL TABLES IN SCHEMA query_service FROM PUBLIC, query_service_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA query_service FROM PUBLIC, query_service_runtime;
GRANT SELECT, INSERT, DELETE ON query_service.projection_inbox TO query_service_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON query_service.projection_checkpoint,
    query_service.order_read_model, query_service.execution_read_model,
    query_service.account_summary_read_model,
    query_service.active_market_reference TO query_service_runtime;
