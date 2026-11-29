-- Local Unified Market Data is an independent source-backed history. Legacy
-- projection, CDC Outbox, and Standard tables remain intact.
CREATE TABLE market_data_projection.unified_generation
(
    singleton                 BOOLEAN      PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    generation_id             UUID         NOT NULL UNIQUE,
    trading_session_id        VARCHAR(128) NOT NULL CHECK (trading_session_id <> ''),
    artifact_day              DATE         NOT NULL,
    artifact_sha256           CHAR(64)     NOT NULL CHECK (artifact_sha256 ~ '^[0-9a-f]{64}$'),
    routing_algorithm_version VARCHAR(128) NOT NULL CHECK (routing_algorithm_version <> ''),
    created_at_unix_ms        BIGINT       NOT NULL CHECK (created_at_unix_ms >= 0)
);

CREATE TABLE market_data_projection.unified_partition_progress
(
    partition_id         INTEGER PRIMARY KEY CHECK (partition_id BETWEEN 0 AND 4),
    expected_next_offset BIGINT  NOT NULL CHECK (expected_next_offset > 0),
    prefix_sha256        BYTEA   NOT NULL CHECK (OCTET_LENGTH(prefix_sha256) = 32),
    generation_id        UUID    NOT NULL REFERENCES market_data_projection.unified_generation (generation_id),
    updated_at_unix_ms   BIGINT  NOT NULL CHECK (updated_at_unix_ms >= 0)
);

-- Physical source positions are retained even when they repeat a prior
-- business event or leave the visible snapshot unchanged.
CREATE TABLE market_data_projection.unified_source_inbox
(
    partition_id       INTEGER NOT NULL CHECK (partition_id BETWEEN 0 AND 4),
    offset_value       BIGINT  NOT NULL CHECK (offset_value >= 0),
    event_id           BYTEA   NOT NULL CHECK (OCTET_LENGTH(event_id) = 32),
    payload_sha256     BYTEA   NOT NULL CHECK (OCTET_LENGTH(payload_sha256) = 32),
    source_input_offset BIGINT NOT NULL CHECK (source_input_offset >= 0),
    generation_id      UUID    NOT NULL REFERENCES market_data_projection.unified_generation (generation_id),
    received_at_unix_ms BIGINT NOT NULL CHECK (received_at_unix_ms >= 0),
    PRIMARY KEY (partition_id, offset_value)
);

CREATE INDEX unified_source_inbox_event_id_idx
    ON market_data_projection.unified_source_inbox (event_id);

CREATE TABLE market_data_projection.unified_order_book_entries
(
    order_id               UUID         PRIMARY KEY,
    venue_mic              CHAR(4)      NOT NULL CHECK (venue_mic IN ('XTAI', 'ROCO')),
    symbol                 VARCHAR(12)  NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,12}$'),
    side                   CHAR(1)      NOT NULL CHECK (side IN ('B', 'S')),
    price_units            BIGINT       NOT NULL CHECK (price_units > 0),
    leaves_quantity_shares BIGINT       NOT NULL CHECK (leaves_quantity_shares > 0),
    last_event_id          BYTEA        NOT NULL CHECK (OCTET_LENGTH(last_event_id) = 32)
);

CREATE INDEX unified_order_book_top_five_idx
    ON market_data_projection.unified_order_book_entries (venue_mic, symbol, side, price_units);

CREATE TABLE market_data_projection.unified_instrument_latest
(
    venue_mic           CHAR(4)     NOT NULL CHECK (venue_mic IN ('XTAI', 'ROCO')),
    symbol              VARCHAR(12) NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,12}$'),
    instrument_sequence BIGINT      NOT NULL CHECK (instrument_sequence > 0),
    snapshot_payload    BYTEA       NOT NULL CHECK (OCTET_LENGTH(snapshot_payload) > 0),
    source_event_id     BYTEA       NOT NULL CHECK (OCTET_LENGTH(source_event_id) = 32),
    source_partition_id INTEGER     NOT NULL CHECK (source_partition_id BETWEEN 0 AND 4),
    source_offset_value BIGINT      NOT NULL CHECK (source_offset_value >= 0),
    generation_id       UUID        NOT NULL REFERENCES market_data_projection.unified_generation (generation_id),
    updated_at_unix_ms  BIGINT      NOT NULL CHECK (updated_at_unix_ms >= 0),
    PRIMARY KEY (venue_mic, symbol)
);
