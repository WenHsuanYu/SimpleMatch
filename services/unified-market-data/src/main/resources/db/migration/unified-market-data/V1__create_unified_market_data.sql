-- Bootstrap must provision the unified_market_data schema before Flyway runs.
-- This owner owns only durable source-backed state; there is no second-topic
-- publication Outbox, Redis cache, or legacy Projection state in this V1.
CREATE TABLE unified_market_data.unified_generation
(
    singleton                 BOOLEAN      PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    generation_id             UUID         NOT NULL UNIQUE,
    trading_session_id        VARCHAR(128) NOT NULL CHECK (trading_session_id <> ''),
    artifact_day              DATE         NOT NULL,
    artifact_sha256           CHAR(64)     NOT NULL CHECK (artifact_sha256 ~ '^[0-9a-f]{64}$'),
    matching_image_digest     VARCHAR(71)  NOT NULL CHECK (matching_image_digest ~ '^sha256:[0-9a-f]{64}$'),
    commands_topic_id         VARCHAR(22)  NOT NULL CHECK (commands_topic_id ~ '^[A-Za-z0-9_-]{22}$'),
    events_topic_id           VARCHAR(22)  NOT NULL CHECK (events_topic_id ~ '^[A-Za-z0-9_-]{22}$'),
    open_barriers_sha256      BYTEA        NOT NULL CHECK (OCTET_LENGTH(open_barriers_sha256) = 32),
    routing_algorithm_version VARCHAR(128) NOT NULL CHECK (routing_algorithm_version <> ''),
    created_at_unix_ms        BIGINT       NOT NULL CHECK (created_at_unix_ms >= 0)
);

CREATE TABLE unified_market_data.unified_partition_progress
(
    partition_id         INTEGER PRIMARY KEY CHECK (partition_id BETWEEN 0 AND 4),
    expected_next_offset BIGINT  NOT NULL CHECK (expected_next_offset >= 0),
    prefix_sha256        BYTEA   NOT NULL CHECK (OCTET_LENGTH(prefix_sha256) = 32),
    source_provenance_sha256 BYTEA NOT NULL CHECK (OCTET_LENGTH(source_provenance_sha256) = 32),
    generation_id        UUID    NOT NULL REFERENCES unified_market_data.unified_generation (generation_id),
    updated_at_unix_ms   BIGINT  NOT NULL CHECK (updated_at_unix_ms >= 0)
);

-- Store one identity for every physical source offset, including duplicate
-- business events and records without visible snapshot changes.
CREATE TABLE unified_market_data.unified_source_inbox
(
    partition_id        INTEGER NOT NULL CHECK (partition_id BETWEEN 0 AND 4),
    offset_value        BIGINT  NOT NULL CHECK (offset_value >= 0),
    event_id            BYTEA   NOT NULL CHECK (OCTET_LENGTH(event_id) = 32),
    payload_sha256      BYTEA   NOT NULL CHECK (OCTET_LENGTH(payload_sha256) = 32),
    source_input_offset BIGINT  NOT NULL CHECK (source_input_offset >= 0),
    generation_id       UUID    NOT NULL REFERENCES unified_market_data.unified_generation (generation_id),
    received_at_unix_ms BIGINT  NOT NULL CHECK (received_at_unix_ms >= 0),
    PRIMARY KEY (partition_id, offset_value)
);

CREATE INDEX unified_source_inbox_event_id_idx
    ON unified_market_data.unified_source_inbox (event_id);

CREATE TABLE unified_market_data.unified_order_book_entries
(
    order_id               UUID         PRIMARY KEY,
    account_id             UUID         NOT NULL,
    generation_id          UUID         NOT NULL REFERENCES unified_market_data.unified_generation (generation_id),
    venue_mic              CHAR(4)      NOT NULL CHECK (venue_mic IN ('XTAI', 'ROCO')),
    symbol                 VARCHAR(12)  NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,12}$'),
    side                   CHAR(1)      NOT NULL CHECK (side IN ('B', 'S')),
    price_units            BIGINT       NOT NULL CHECK (price_units > 0),
    leaves_quantity_shares BIGINT       NOT NULL CHECK (leaves_quantity_shares > 0),
    last_event_id          BYTEA        NOT NULL CHECK (OCTET_LENGTH(last_event_id) = 32)
);

CREATE INDEX unified_order_book_top_five_idx
    ON unified_market_data.unified_order_book_entries (venue_mic, symbol, side, price_units);

CREATE TABLE unified_market_data.unified_instrument_latest
(
    venue_mic           CHAR(4)     NOT NULL CHECK (venue_mic IN ('XTAI', 'ROCO')),
    symbol              VARCHAR(12) NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,12}$'),
    instrument_sequence BIGINT      NOT NULL CHECK (instrument_sequence > 0),
    snapshot_payload    BYTEA       NOT NULL CHECK (OCTET_LENGTH(snapshot_payload) > 0),
    source_event_id     BYTEA       NOT NULL CHECK (OCTET_LENGTH(source_event_id) = 32),
    source_partition_id INTEGER     NOT NULL CHECK (source_partition_id BETWEEN 0 AND 4),
    source_offset_value BIGINT      NOT NULL CHECK (source_offset_value >= 0),
    generation_id       UUID        NOT NULL REFERENCES unified_market_data.unified_generation (generation_id),
    updated_at_unix_ms  BIGINT      NOT NULL CHECK (updated_at_unix_ms >= 0),
    PRIMARY KEY (venue_mic, symbol)
);

REVOKE ALL ON ALL TABLES IN SCHEMA unified_market_data FROM PUBLIC, unified_market_data_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA unified_market_data FROM PUBLIC, unified_market_data_runtime;
GRANT SELECT, INSERT ON unified_market_data.unified_generation,
    unified_market_data.unified_source_inbox TO unified_market_data_runtime;
GRANT SELECT, INSERT, UPDATE ON unified_market_data.unified_partition_progress
    TO unified_market_data_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON unified_market_data.unified_order_book_entries,
    unified_market_data.unified_instrument_latest TO unified_market_data_runtime;
