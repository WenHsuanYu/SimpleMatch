-- Append-only anonymized public trade history surviving daily Kafka topic retirement.
CREATE TABLE market_data.market_data_trades
(
    event_id            BYTEA        PRIMARY KEY CHECK (OCTET_LENGTH(event_id) = 20),
    trading_day         DATE         NOT NULL,
    trading_session_id  VARCHAR(128) NOT NULL CHECK (trading_session_id <> ''),
    venue_mic           CHAR(4)      NOT NULL CHECK (venue_mic IN ('XTAI', 'ROCO')),
    symbol              VARCHAR(12)  NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,12}$'),
    executed_at_unix_ms BIGINT       NOT NULL CHECK (executed_at_unix_ms >= 0),
    price_units         BIGINT       NOT NULL CHECK (price_units > 0),
    quantity_shares     BIGINT       NOT NULL CHECK (quantity_shares > 0),
    aggressor_side      CHAR(1)      NOT NULL CHECK (aggressor_side IN ('B', 'S')),
    source_topic_id     VARCHAR(22)  NOT NULL CHECK (source_topic_id ~ '^[A-Za-z0-9_-]{22}$'),
    source_partition_id INTEGER      NOT NULL CHECK (source_partition_id BETWEEN 0 AND 14),
    source_offset_value BIGINT       NOT NULL CHECK (source_offset_value >= 0),
    source_input_offset BIGINT       NOT NULL CHECK (source_input_offset >= 0),
    generation_id       UUID         NOT NULL
) WITH (
    autovacuum_vacuum_insert_scale_factor = 0.05,
    autovacuum_vacuum_insert_threshold = 1000
);

-- Single rightmost-slice covering unique index serving ListTrades (#408),
-- ListCandles Index-Only Scans (#410), and O(log N) Previous Close (#411).
CREATE UNIQUE INDEX market_data_trades_day_instrument_offset_idx
    ON market_data.market_data_trades
    (trading_day, venue_mic, symbol, source_offset_value)
    INCLUDE (executed_at_unix_ms, price_units, quantity_shares);

-- Durable proof that an approved trading day's public market trades are complete
-- through the verified final Matching boundaries across all selected partitions.
CREATE TABLE market_data.market_data_completed_days
(
    trading_day               DATE         PRIMARY KEY,
    trading_session_id        VARCHAR(128) NOT NULL UNIQUE CHECK (trading_session_id <> ''),
    generation_id             UUID         NOT NULL UNIQUE,
    artifact_sha256           CHAR(64)     NOT NULL CHECK (artifact_sha256 ~ '^[0-9a-f]{64}$'),
    routing_algorithm_version VARCHAR(128) NOT NULL CHECK (routing_algorithm_version <> ''),
    commands_topic_id         VARCHAR(22)  NOT NULL CHECK (commands_topic_id ~ '^[A-Za-z0-9_-]{22}$'),
    events_topic_id           VARCHAR(22)  NOT NULL CHECK (events_topic_id ~ '^[A-Za-z0-9_-]{22}$'),
    partition_count           INTEGER      NOT NULL CHECK (partition_count IN (5, 15)),
    completed_at_unix_ms      BIGINT       NOT NULL CHECK (completed_at_unix_ms >= 0)
);

CREATE TABLE market_data.market_data_completed_day_partitions
(
    trading_day              DATE    NOT NULL
        REFERENCES market_data.market_data_completed_days (trading_day),
    partition_id             INTEGER NOT NULL CHECK (partition_id BETWEEN 0 AND 14),
    final_next_offset        BIGINT  NOT NULL CHECK (final_next_offset >= 0),
    prefix_sha256            BYTEA   NOT NULL CHECK (OCTET_LENGTH(prefix_sha256) = 32),
    source_provenance_sha256 BYTEA   NOT NULL CHECK (OCTET_LENGTH(source_provenance_sha256) = 32),
    PRIMARY KEY (trading_day, partition_id)
);

REVOKE ALL ON market_data.market_data_trades,
    market_data.market_data_completed_days,
    market_data.market_data_completed_day_partitions FROM PUBLIC, market_data_runtime;
GRANT SELECT, INSERT ON market_data.market_data_trades,
    market_data.market_data_completed_days,
    market_data.market_data_completed_day_partitions TO market_data_runtime;
