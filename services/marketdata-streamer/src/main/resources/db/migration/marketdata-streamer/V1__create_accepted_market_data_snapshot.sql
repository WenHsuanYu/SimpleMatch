CREATE TABLE marketdata_streamer.accepted_market_data_snapshot (
    venue_mic           CHAR(4)     NOT NULL CHECK (venue_mic IN ('XTAI', 'ROCO')),
    symbol              VARCHAR(12) NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,12}$'),
    instrument_sequence BIGINT      NOT NULL CHECK (instrument_sequence > 0),
    snapshot_payload    BYTEA       NOT NULL CHECK (OCTET_LENGTH(snapshot_payload) > 0),
    PRIMARY KEY (venue_mic, symbol)
);
