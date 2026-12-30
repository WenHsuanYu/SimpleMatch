-- An empty account_service schema is created and owned by the database bootstrap.
-- This current-state V1 must run as the nonprivileged Account migrator.
CREATE TABLE account_service.account_limits
(
    account_id           UUID           NOT NULL,
    trading_day          DATE           NOT NULL,
    currency             VARCHAR(3)     NOT NULL,
    limit_total_notional NUMERIC(38, 4) NOT NULL,
    reserved_notional    NUMERIC(38, 4) NOT NULL DEFAULT 0,
    utilized_notional    NUMERIC(38, 4) NOT NULL DEFAULT 0,
    available_notional   NUMERIC(38, 4) NOT NULL,
    version              BIGINT         NOT NULL DEFAULT 0,
    updated_at_unix_ms   BIGINT         NOT NULL,
    PRIMARY KEY (account_id, trading_day),
    CONSTRAINT ck_account_limits_currency CHECK (currency = 'TWD'),
    CONSTRAINT ck_account_limits_notional_values CHECK (
        limit_total_notional >= 0
            AND reserved_notional >= 0
            AND utilized_notional >= 0
            AND available_notional >= 0
            AND available_notional =
                limit_total_notional - reserved_notional - utilized_notional),
    CONSTRAINT ck_account_limits_updated_at CHECK (updated_at_unix_ms >= 0),
    CONSTRAINT ck_account_limits_finite_amounts CHECK (
        limit_total_notional <= 9999999999999999999999999999999999.9999
            AND reserved_notional <= 9999999999999999999999999999999999.9999
            AND utilized_notional <= 9999999999999999999999999999999999.9999
            AND available_notional <= 9999999999999999999999999999999999.9999)
);

CREATE TABLE account_service.account_positions
(
    account_id         UUID        NOT NULL,
    symbol             VARCHAR(12) NOT NULL,
    long_qty           BIGINT      NOT NULL DEFAULT 0,
    short_qty          BIGINT      NOT NULL DEFAULT 0,
    reserved_long_qty  BIGINT      NOT NULL DEFAULT 0,
    reserved_short_qty BIGINT      NOT NULL DEFAULT 0,
    version            BIGINT      NOT NULL DEFAULT 0,
    updated_at_unix_ms BIGINT      NOT NULL,
    PRIMARY KEY (account_id, symbol),
    CONSTRAINT ck_account_positions_symbol CHECK (symbol ~ '^[A-Z0-9]{1,12}$'),
    CONSTRAINT ck_account_positions_quantities CHECK (long_qty >= 0 AND short_qty >= 0),
    CONSTRAINT ck_account_positions_reserved_quantities CHECK (
        reserved_long_qty >= 0 AND reserved_short_qty >= 0
            AND reserved_long_qty <= long_qty AND reserved_short_qty <= short_qty),
    CONSTRAINT ck_account_positions_updated_at CHECK (updated_at_unix_ms >= 0)
);

CREATE TABLE account_service.account_reservations
(
    request_id          UUID           PRIMARY KEY,
    order_id            UUID           NOT NULL,
    account_id          UUID           NOT NULL,
    symbol              VARCHAR(12)    NOT NULL,
    venue_mic           VARCHAR(4)     NOT NULL,
    trading_day         DATE           NOT NULL,
    side                VARCHAR(16)    NOT NULL,
    quantity            BIGINT         NOT NULL,
    limit_price         NUMERIC(19, 4),
    reserved_notional   NUMERIC(19, 4) NOT NULL DEFAULT 0,
    status              VARCHAR(64)    NOT NULL,
    reason_code         VARCHAR(255)   NOT NULL DEFAULT '',
    reason_text         TEXT           NOT NULL DEFAULT '',
    created_at_unix_ms  BIGINT         NOT NULL,
    updated_at_unix_ms  BIGINT         NOT NULL,
    remaining_quantity  BIGINT         NOT NULL DEFAULT 0,
    filled_quantity     BIGINT         NOT NULL DEFAULT 0,
    version             BIGINT         NOT NULL DEFAULT 0,
    CONSTRAINT uq_account_reservations_order_id UNIQUE (order_id),
    CONSTRAINT ck_account_reservations_request_order CHECK (request_id = order_id),
    CONSTRAINT ck_account_reservations_side CHECK (
        CASE side WHEN 'SIDE_BUY' THEN TRUE WHEN 'SIDE_SELL' THEN TRUE ELSE FALSE END),
    CONSTRAINT ck_account_reservations_quantity CHECK (quantity > 0),
    CONSTRAINT ck_account_reservations_limit_price CHECK (
        limit_price IS NULL OR (limit_price > 0 AND limit_price <= 922337203685477.5807)),
    CONSTRAINT ck_account_reservations_reserved_notional CHECK (reserved_notional >= 0),
    CONSTRAINT ck_account_reservations_status CHECK (
        CASE status
            WHEN 'RESERVATION_STATUS_ACCEPTED' THEN TRUE
            WHEN 'RESERVATION_STATUS_REJECTED' THEN TRUE
            WHEN 'RESERVATION_STATUS_RELEASED' THEN TRUE
            WHEN 'RESERVATION_STATUS_APPLIED' THEN TRUE
            ELSE FALSE
        END),
    CONSTRAINT ck_account_reservations_timestamps CHECK (
        created_at_unix_ms >= 0 AND updated_at_unix_ms >= created_at_unix_ms),
    CONSTRAINT ck_account_reservations_venue_mic CHECK (
        CASE venue_mic WHEN 'XTAI' THEN TRUE WHEN 'ROCO' THEN TRUE ELSE FALSE END),
    CONSTRAINT ck_account_reservations_symbol CHECK (symbol ~ '^[A-Z0-9]{1,12}$'),
    CONSTRAINT ck_account_reservations_fixed_point_range CHECK (
        reserved_notional <= 922337203685477.5807
            AND (limit_price IS NULL OR quantity * limit_price <= 922337203685477.5807)),
    CONSTRAINT ck_account_reservations_fill_quantities CHECK (
        filled_quantity >= 0 AND filled_quantity <= quantity AND remaining_quantity >= 0
            AND CASE status
                WHEN 'RESERVATION_STATUS_ACCEPTED' THEN
                    remaining_quantity > 0 AND remaining_quantity = quantity - filled_quantity
                WHEN 'RESERVATION_STATUS_REJECTED' THEN
                    filled_quantity = 0 AND remaining_quantity = quantity AND reserved_notional = 0
                WHEN 'RESERVATION_STATUS_RELEASED' THEN
                    remaining_quantity = 0 AND reserved_notional = 0
                WHEN 'RESERVATION_STATUS_APPLIED' THEN
                    filled_quantity = quantity AND remaining_quantity = 0 AND reserved_notional = 0
                ELSE FALSE
            END),
    CONSTRAINT ck_account_reservations_outcome_reasons CHECK (
        CASE status
            WHEN 'RESERVATION_STATUS_REJECTED' THEN
                reason_code ~ '^[A-Z][A-Z0-9_]*$' AND reason_text <> ''
            WHEN 'RESERVATION_STATUS_ACCEPTED' THEN reason_code = '' AND reason_text = ''
            WHEN 'RESERVATION_STATUS_APPLIED' THEN reason_code = '' AND reason_text = ''
            WHEN 'RESERVATION_STATUS_RELEASED' THEN TRUE
            ELSE FALSE
        END)
);

CREATE TABLE account_service.reservation_request_locks
(
    request_id         UUID PRIMARY KEY,
    created_at_unix_ms BIGINT NOT NULL,
    CONSTRAINT ck_reservation_request_locks_created_at CHECK (created_at_unix_ms >= 0)
);

CREATE TABLE account_service.outbox
(
    id                 BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    event_id           UUID         NOT NULL UNIQUE,
    topic              VARCHAR(255) NOT NULL,
    message_key        VARCHAR(255) NOT NULL,
    kafka_partition_id INTEGER,
    payload            BYTEA        NOT NULL,
    payload_type       VARCHAR(255) NOT NULL,
    headers_json       TEXT         NOT NULL,
    aggregate_type     VARCHAR(255) NOT NULL,
    aggregate_id       VARCHAR(255) NOT NULL,
    created_at_unix_ms BIGINT       NOT NULL,
    created_at         TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    CONSTRAINT ck_account_outbox_required_text CHECK (
        LENGTH(TRIM(topic)) > 0 AND LENGTH(TRIM(message_key)) > 0
            AND LENGTH(TRIM(payload_type)) > 0 AND LENGTH(TRIM(headers_json)) > 0
            AND LENGTH(TRIM(aggregate_type)) > 0),
    CONSTRAINT ck_account_outbox_payload CHECK (OCTET_LENGTH(payload) > 0),
    CONSTRAINT ck_account_outbox_created_at CHECK (created_at_unix_ms >= 0)
);

CREATE INDEX idx_account_outbox_created_at
    ON account_service.outbox (created_at_unix_ms, id);

CREATE TABLE account_service.matching_event_inbox
(
    consumer_name       VARCHAR(64) NOT NULL,
    event_id            BYTEA       NOT NULL,
    payload_sha256      BYTEA       NOT NULL,
    received_at_unix_ms BIGINT      NOT NULL,
    PRIMARY KEY (consumer_name, event_id),
    CONSTRAINT ck_account_matching_event_inbox_consumer
        CHECK (LENGTH(TRIM(consumer_name)) > 0),
    CONSTRAINT ck_account_matching_event_inbox_event_id
        CHECK (OCTET_LENGTH(event_id) = 20),
    CONSTRAINT ck_account_matching_event_inbox_payload_sha256
        CHECK (OCTET_LENGTH(payload_sha256) = 32),
    CONSTRAINT ck_account_matching_event_inbox_received_at
        CHECK (received_at_unix_ms >= 0)
);

CREATE TABLE account_service.matching_event_consumer_progress
(
    consumer_name         VARCHAR(64) NOT NULL,
    partition_id          SMALLINT    NOT NULL,
    last_processed_offset BIGINT      NOT NULL,
    updated_at_unix_ms    BIGINT      NOT NULL,
    source_topic_id       VARCHAR(36),
    last_event_id         BYTEA,
    PRIMARY KEY (consumer_name, partition_id),
    CONSTRAINT ck_account_matching_event_progress_partition CHECK (
        partition_id BETWEEN 0 AND 14),
    CONSTRAINT ck_account_matching_event_progress_offset
        CHECK (last_processed_offset >= 0
            OR (last_processed_offset = -1 AND source_topic_id IS NOT NULL)),
    CONSTRAINT ck_account_matching_event_progress_updated_at CHECK (updated_at_unix_ms >= 0),
    CONSTRAINT ck_account_matching_event_source_topic_id
        CHECK (source_topic_id IS NULL OR LENGTH(TRIM(source_topic_id)) > 0),
    CONSTRAINT ck_account_matching_event_progress_identity
        CHECK ((source_topic_id IS NULL OR last_processed_offset = -1)
            AND last_event_id IS NULL
            OR (source_topic_id IS NOT NULL AND last_processed_offset >= 0
                AND last_event_id IS NOT NULL AND OCTET_LENGTH(last_event_id) = 20))
);

CREATE TABLE account_service.matching_event_consumer_quarantines
(
    consumer_name          VARCHAR(64)  NOT NULL,
    topic                  VARCHAR(128) NOT NULL,
    partition_id           SMALLINT     NOT NULL,
    offset_value           BIGINT       NOT NULL,
    event_id               BYTEA,
    payload_sha256         BYTEA        NOT NULL,
    reason                 TEXT         NOT NULL,
    status                 VARCHAR(11)  NOT NULL,
    quarantined_at_unix_ms BIGINT       NOT NULL,
    recovered_at_unix_ms   BIGINT,
    PRIMARY KEY (consumer_name, topic, partition_id, offset_value),
    CONSTRAINT ck_account_matching_event_quarantine_partition CHECK (
        partition_id BETWEEN 0 AND 14),
    CONSTRAINT ck_account_matching_event_quarantine_offset CHECK (offset_value >= 0),
    CONSTRAINT ck_account_matching_event_quarantine_event_id CHECK (
        event_id IS NULL OR OCTET_LENGTH(event_id) = 20),
    CONSTRAINT ck_account_matching_event_quarantine_payload_sha256 CHECK (
        OCTET_LENGTH(payload_sha256) = 32),
    CONSTRAINT ck_account_matching_event_quarantine_status CHECK (
        status = 'QUARANTINED' OR status = 'RECOVERED'),
    CONSTRAINT ck_account_matching_event_quarantine_timestamp CHECK (
        quarantined_at_unix_ms >= 0
            AND (recovered_at_unix_ms IS NULL
                OR recovered_at_unix_ms >= quarantined_at_unix_ms)),
    CONSTRAINT ck_account_matching_event_quarantine_lifecycle CHECK (
        (status = 'QUARANTINED' AND recovered_at_unix_ms IS NULL)
            OR (status = 'RECOVERED' AND recovered_at_unix_ms IS NOT NULL))
);

CREATE INDEX idx_account_matching_event_quarantine_open
    ON account_service.matching_event_consumer_quarantines
        (consumer_name, topic, partition_id, offset_value)
    WHERE status = 'QUARANTINED';

REVOKE ALL ON ALL TABLES IN SCHEMA account_service FROM PUBLIC, account_service_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA account_service FROM PUBLIC, account_service_runtime;
GRANT SELECT, INSERT, UPDATE ON account_service.account_limits,
    account_service.account_positions, account_service.account_reservations,
    account_service.reservation_request_locks,
    account_service.matching_event_consumer_progress,
    account_service.matching_event_consumer_quarantines TO account_service_runtime;
GRANT SELECT, INSERT ON account_service.outbox,
    account_service.matching_event_inbox TO account_service_runtime;
