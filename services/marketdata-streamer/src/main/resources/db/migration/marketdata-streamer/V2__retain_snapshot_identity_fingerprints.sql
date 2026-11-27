CREATE TABLE marketdata_streamer.snapshot_identity_fingerprint (
    event_id             BYTEA NOT NULL CHECK (OCTET_LENGTH(event_id) = 32),
    business_sha256      BYTEA NOT NULL CHECK (OCTET_LENGTH(business_sha256) = 32),
    PRIMARY KEY (event_id)
);
