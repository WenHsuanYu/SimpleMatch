CREATE TABLE quickfix_gateway.matching_event_inbox
(
    consumer_name       VARCHAR(64) NOT NULL,
    event_id            BYTEA       NOT NULL,
    payload_sha256      BYTEA       NOT NULL,
    raw_payload         BYTEA       NOT NULL,
    received_at_unix_ms BIGINT      NOT NULL,
    PRIMARY KEY (consumer_name, event_id),
    CONSTRAINT ck_qfg_inbox_consumer_name CHECK (LENGTH(TRIM(consumer_name)) > 0),
    CONSTRAINT ck_qfg_inbox_event_id CHECK (OCTET_LENGTH(event_id) = 20),
    CONSTRAINT ck_qfg_inbox_payload_sha256 CHECK (OCTET_LENGTH(payload_sha256) = 32),
    CONSTRAINT ck_qfg_inbox_received_at CHECK (received_at_unix_ms >= 0)
);

CREATE TABLE quickfix_gateway.fix_delivery_intents
(
    event_id                BYTEA        NOT NULL,
    recipient_order_id      UUID         NOT NULL,
    delivery_index          SMALLINT     NOT NULL,
    source_partition        SMALLINT     NOT NULL,
    source_offset           BIGINT       NOT NULL,
    session_id              TEXT         NOT NULL,
    order_id                VARCHAR(66)  NOT NULL,
    client_order_id         VARCHAR(64)  NOT NULL,
    symbol                  VARCHAR(12)  NOT NULL,
    side                    SMALLINT     NOT NULL,
    order_quantity          BIGINT       NOT NULL,
    exec_id                 VARCHAR(80)  NOT NULL,
    exec_type               CHAR(1)      NOT NULL,
    ord_status              CHAR(1)      NOT NULL,
    last_quantity           BIGINT       NOT NULL,
    last_price_units        BIGINT       NOT NULL,
    cumulative_quantity     BIGINT       NOT NULL,
    leaves_quantity         BIGINT       NOT NULL,
    average_price_units     BIGINT       NOT NULL,
    text                    VARCHAR(128) NOT NULL,
    transact_time_unix_ms   BIGINT,
    status                  VARCHAR(7)   NOT NULL,
    created_at_unix_ms      BIGINT       NOT NULL,
    sent_at_unix_ms         BIGINT,
    PRIMARY KEY (event_id, recipient_order_id),
    CONSTRAINT ck_qfg_delivery_event_id CHECK (OCTET_LENGTH(event_id) = 20),
    CONSTRAINT ck_qfg_delivery_index CHECK (delivery_index >= 0 AND delivery_index <= 1),
    CONSTRAINT ck_qfg_delivery_partition CHECK (source_partition BETWEEN 0 AND 14),
    CONSTRAINT ck_qfg_delivery_offset CHECK (source_offset >= 0),
    CONSTRAINT ck_qfg_delivery_session CHECK (LENGTH(TRIM(session_id)) > 0),
    CONSTRAINT ck_qfg_delivery_identity CHECK (
        LENGTH(TRIM(order_id)) > 0
        AND LENGTH(TRIM(client_order_id)) > 0
        AND LENGTH(TRIM(symbol)) > 0
        AND LENGTH(TRIM(exec_id)) > 0
    ),
    CONSTRAINT ck_qfg_delivery_side CHECK (side >= 1 AND side <= 2),
    CONSTRAINT ck_qfg_delivery_order_quantity CHECK (order_quantity > 0),
    CONSTRAINT ck_qfg_delivery_quantities CHECK (
        last_quantity >= 0
        AND last_price_units >= 0
        AND cumulative_quantity >= 0
        AND leaves_quantity >= 0
        AND average_price_units >= 0
    ),
    CONSTRAINT ck_qfg_delivery_status CHECK (status = 'PENDING' OR status = 'SENT'),
    CONSTRAINT ck_qfg_delivery_send_state CHECK (
        (status = 'PENDING' AND sent_at_unix_ms IS NULL)
        OR (status = 'SENT' AND sent_at_unix_ms IS NOT NULL)
    ),
    CONSTRAINT ck_qfg_delivery_created_at CHECK (created_at_unix_ms >= 0),
    CONSTRAINT ck_qfg_delivery_sent_at CHECK (sent_at_unix_ms IS NULL OR sent_at_unix_ms >= 0),
    CONSTRAINT ck_qfg_delivery_transact_time CHECK (
        (exec_type = 'F' AND transact_time_unix_ms IS NOT NULL AND transact_time_unix_ms >= 0)
        OR (exec_type <> 'F' AND transact_time_unix_ms IS NULL)
    )
);

CREATE INDEX idx_qfg_delivery_pending
    ON quickfix_gateway.fix_delivery_intents (status, source_partition, source_offset, delivery_index);

CREATE TABLE quickfix_gateway.matching_consumer_progress
(
    consumer_name        VARCHAR(64) NOT NULL,
    partition_id         SMALLINT    NOT NULL,
    last_processed_offset BIGINT     NOT NULL,
    updated_at_unix_ms   BIGINT      NOT NULL,
    source_topic_id       VARCHAR(36),
    last_event_id         BYTEA,
    PRIMARY KEY (consumer_name, partition_id),
    CONSTRAINT ck_qfg_progress_partition CHECK (partition_id BETWEEN 0 AND 14),
    CONSTRAINT ck_qfg_progress_offset
        CHECK (last_processed_offset >= 0
            OR (last_processed_offset = -1 AND source_topic_id IS NOT NULL)),
    CONSTRAINT ck_qfg_progress_updated_at CHECK (updated_at_unix_ms >= 0),
    CONSTRAINT ck_qfg_progress_source_topic_id
        CHECK (source_topic_id IS NULL OR LENGTH(TRIM(source_topic_id)) > 0),
    CONSTRAINT ck_qfg_progress_event_identity
        CHECK ((source_topic_id IS NULL OR last_processed_offset = -1)
            AND last_event_id IS NULL
            OR (source_topic_id IS NOT NULL AND last_processed_offset >= 0
                AND last_event_id IS NOT NULL AND OCTET_LENGTH(last_event_id) = 20))
);

CREATE TABLE quickfix_gateway.matching_consumer_quarantines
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
    CONSTRAINT ck_qfg_quarantine_partition CHECK (partition_id BETWEEN 0 AND 14),
    CONSTRAINT ck_qfg_quarantine_offset CHECK (offset_value >= 0),
    CONSTRAINT ck_qfg_quarantine_event_id CHECK (event_id IS NULL OR OCTET_LENGTH(event_id) = 20),
    CONSTRAINT ck_qfg_quarantine_payload_hash CHECK (OCTET_LENGTH(payload_sha256) = 32),
    CONSTRAINT ck_qfg_quarantine_status CHECK (status = 'QUARANTINED' OR status = 'RECOVERED'),
    CONSTRAINT ck_qfg_quarantine_timestamps CHECK (
        quarantined_at_unix_ms >= 0
        AND (recovered_at_unix_ms IS NULL OR recovered_at_unix_ms >= 0)
    ),
    CONSTRAINT ck_qfg_quarantine_recovered CHECK (
        (status = 'QUARANTINED' AND recovered_at_unix_ms IS NULL)
        OR (status = 'RECOVERED' AND recovered_at_unix_ms IS NOT NULL)
    )
);

CREATE TABLE quickfix_gateway.sessions
(
    beginstring       CHAR(8)    NOT NULL,
    sendercompid      VARCHAR(64) NOT NULL,
    sendersubid       VARCHAR(64) NOT NULL,
    senderlocid       VARCHAR(64) NOT NULL,
    targetcompid      VARCHAR(64) NOT NULL,
    targetsubid       VARCHAR(64) NOT NULL,
    targetlocid       VARCHAR(64) NOT NULL,
    session_qualifier VARCHAR(64) NOT NULL,
    creation_time     TIMESTAMP   NOT NULL,
    incoming_seqnum   INTEGER     NOT NULL,
    outgoing_seqnum   INTEGER     NOT NULL,
    PRIMARY KEY (
        beginstring, sendercompid, sendersubid, senderlocid, targetcompid, targetsubid,
        targetlocid, session_qualifier
    )
);

CREATE TABLE quickfix_gateway.messages
(
    beginstring       CHAR(8)    NOT NULL,
    sendercompid      VARCHAR(64) NOT NULL,
    sendersubid       VARCHAR(64) NOT NULL,
    senderlocid       VARCHAR(64) NOT NULL,
    targetcompid      VARCHAR(64) NOT NULL,
    targetsubid       VARCHAR(64) NOT NULL,
    targetlocid       VARCHAR(64) NOT NULL,
    session_qualifier VARCHAR(64) NOT NULL,
    msgseqnum         INTEGER     NOT NULL,
    message           TEXT        NOT NULL,
    PRIMARY KEY (
        beginstring, sendercompid, sendersubid, senderlocid, targetcompid, targetsubid,
        targetlocid, session_qualifier, msgseqnum
    )
);

CREATE SEQUENCE quickfix_gateway.event_log_sequence;

CREATE TABLE quickfix_gateway.event_log
(
    id                BIGINT DEFAULT NEXTVAL('quickfix_gateway.event_log_sequence'),
    time              TIMESTAMP   NOT NULL,
    beginstring       CHAR(8)     NOT NULL,
    sendercompid      VARCHAR(64) NOT NULL,
    sendersubid       VARCHAR(64) NOT NULL,
    senderlocid       VARCHAR(64) NOT NULL,
    targetcompid      VARCHAR(64) NOT NULL,
    targetsubid       VARCHAR(64) NOT NULL,
    targetlocid       VARCHAR(64) NOT NULL,
    session_qualifier VARCHAR(64),
    text              TEXT        NOT NULL,
    PRIMARY KEY (id)
);

CREATE SEQUENCE quickfix_gateway.messages_log_sequence;

CREATE TABLE quickfix_gateway.messages_log
(
    id                BIGINT DEFAULT NEXTVAL('quickfix_gateway.messages_log_sequence'),
    time              TIMESTAMP   NOT NULL,
    beginstring       CHAR(8)     NOT NULL,
    sendercompid      VARCHAR(64) NOT NULL,
    sendersubid       VARCHAR(64) NOT NULL,
    senderlocid       VARCHAR(64) NOT NULL,
    targetcompid      VARCHAR(64) NOT NULL,
    targetsubid       VARCHAR(64) NOT NULL,
    targetlocid       VARCHAR(64) NOT NULL,
    session_qualifier VARCHAR(64),
    text              TEXT        NOT NULL,
    PRIMARY KEY (id)
);

CREATE TABLE quickfix_gateway.gateway_operation_audit
(
    audit_id           UUID        PRIMARY KEY,
    operation          VARCHAR(18) NOT NULL,
    actor              VARCHAR(128) NOT NULL,
    reason             VARCHAR(192) NOT NULL,
    outcome            VARCHAR(8)  NOT NULL,
    gate_state         VARCHAR(20) NOT NULL,
    readiness          VARCHAR(18) NOT NULL,
    recorded_at_unix_ms BIGINT     NOT NULL,
    CONSTRAINT ck_qfg_operation_audit_operation CHECK (
        operation = 'OPEN'
        OR operation = 'PAUSE_NEW_ORDERS'
        OR operation = 'INTERRUPT_MARKET'
        OR operation = 'CLOSE_DAY'
    ),
    CONSTRAINT ck_qfg_operation_audit_actor CHECK (LENGTH(TRIM(actor)) > 0),
    CONSTRAINT ck_qfg_operation_audit_reason CHECK (LENGTH(TRIM(reason)) > 0),
    CONSTRAINT ck_qfg_operation_audit_outcome CHECK (
        outcome = 'ACCEPTED' OR outcome = 'REJECTED'
    ),
    CONSTRAINT ck_qfg_operation_audit_gate_state CHECK (
        gate_state = 'PRE_OPEN'
        OR gate_state = 'OPEN'
        OR gate_state = 'NEW_ORDERS_PAUSED'
        OR gate_state = 'MARKET_INTERRUPTED'
        OR gate_state = 'CLOSED'
    ),
    CONSTRAINT ck_qfg_operation_audit_readiness CHECK (
        readiness = 'OPEN_ELIGIBLE'
        OR readiness = 'PAUSE_REQUIRED'
        OR readiness = 'INTERRUPT_REQUIRED'
    ),
    CONSTRAINT ck_qfg_operation_audit_recorded_at CHECK (recorded_at_unix_ms >= 0)
);

CREATE INDEX idx_qfg_operation_audit_recorded_at
    ON quickfix_gateway.gateway_operation_audit (recorded_at_unix_ms, audit_id);

CREATE TABLE quickfix_gateway.fix_command_intents
(
    command_id         UUID PRIMARY KEY,
    intent_sequence    BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    trading_day        DATE        NOT NULL,
    sender_comp_id     VARCHAR(7)  NOT NULL,
    target_comp_id     VARCHAR(4)  NOT NULL,
    session_id         TEXT        NOT NULL,
    cl_ord_id          VARCHAR(64) NOT NULL,
    orig_cl_ord_id     VARCHAR(64) NOT NULL,
    fix_order_id       VARCHAR(66) NOT NULL,
    canonical_order_id UUID        NOT NULL,
    venue_mic          VARCHAR(4)  NOT NULL,
    account_id         UUID        NOT NULL,
    broker_code        VARCHAR(4)  NOT NULL CHECK (broker_code ~ '^[A-Z0-9]{4}$'),
    symbol             TEXT        NOT NULL,
    side               TEXT        NOT NULL,
    quantity           TEXT        NOT NULL,
    price              TEXT        NOT NULL,
    order_type         TEXT        NOT NULL,
    tif                TEXT        NOT NULL,
    created_at         BIGINT      NOT NULL CHECK (created_at >= 0),
    state              TEXT        NOT NULL CHECK (state IN ('UNKNOWN','PENDING','ACCEPTED','REJECTED')),
    reason_code        TEXT        NOT NULL,
    reason_text        TEXT        NOT NULL,
    UNIQUE (sender_comp_id, target_comp_id, trading_day, cl_ord_id)
);

CREATE TABLE quickfix_gateway.fix_clients
(
    client_id          TEXT        PRIMARY KEY,
    status             VARCHAR(16) NOT NULL,
    updated_at_unix_ms BIGINT      NOT NULL CHECK (updated_at_unix_ms >= 0),
    CONSTRAINT ck_qfg_fix_clients_id CHECK (LENGTH(TRIM(client_id)) > 0),
    CONSTRAINT ck_qfg_fix_clients_status CHECK (status IN ('ACTIVE', 'DISABLED'))
);

CREATE TABLE quickfix_gateway.fix_client_brokers
(
    broker_code VARCHAR(4) PRIMARY KEY,
    client_id   TEXT       NOT NULL REFERENCES quickfix_gateway.fix_clients (client_id) ON DELETE CASCADE,
    CONSTRAINT ck_qfg_fix_client_brokers_code CHECK (broker_code ~ '^[A-Z0-9]{4}$')
);

CREATE TABLE quickfix_gateway.fix_client_accounts
(
    account_id UUID PRIMARY KEY,
    client_id  TEXT NOT NULL REFERENCES quickfix_gateway.fix_clients (client_id) ON DELETE CASCADE
);

CREATE TABLE quickfix_gateway.fix_counterparties
(
    session_id         TEXT    PRIMARY KEY,
    client_id          TEXT    NOT NULL REFERENCES quickfix_gateway.fix_clients (client_id) ON DELETE CASCADE,
    username           TEXT    NOT NULL,
    password_salt      BYTEA   NOT NULL,
    password_hash      BYTEA   NOT NULL,
    enabled            BOOLEAN NOT NULL,
    updated_at_unix_ms BIGINT  NOT NULL CHECK (updated_at_unix_ms >= 0),
    CONSTRAINT ck_qfg_fix_counterparties_session CHECK (LENGTH(TRIM(session_id)) > 0),
    CONSTRAINT ck_qfg_fix_counterparties_username CHECK (LENGTH(TRIM(username)) > 0),
    CONSTRAINT ck_qfg_fix_counterparties_salt CHECK (OCTET_LENGTH(password_salt) = 16),
    CONSTRAINT ck_qfg_fix_counterparties_hash CHECK (OCTET_LENGTH(password_hash) = 32)
);

REVOKE ALL ON ALL TABLES IN SCHEMA quickfix_gateway FROM PUBLIC, quickfix_gateway_runtime;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA quickfix_gateway FROM PUBLIC, quickfix_gateway_runtime;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA quickfix_gateway FROM PUBLIC, quickfix_gateway_runtime;
GRANT SELECT, INSERT ON quickfix_gateway.matching_event_inbox TO quickfix_gateway_runtime;
GRANT SELECT, INSERT ON quickfix_gateway.fix_command_intents TO quickfix_gateway_runtime;
GRANT UPDATE (state, reason_code, reason_text) ON quickfix_gateway.fix_command_intents
    TO quickfix_gateway_runtime;
GRANT SELECT, INSERT, UPDATE ON quickfix_gateway.fix_delivery_intents,
    quickfix_gateway.matching_consumer_progress,
    quickfix_gateway.matching_consumer_quarantines TO quickfix_gateway_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON quickfix_gateway.sessions,
    quickfix_gateway.messages,
    quickfix_gateway.fix_clients,
    quickfix_gateway.fix_client_brokers,
    quickfix_gateway.fix_client_accounts,
    quickfix_gateway.fix_counterparties TO quickfix_gateway_runtime;
GRANT INSERT ON quickfix_gateway.gateway_operation_audit, quickfix_gateway.event_log,
    quickfix_gateway.messages_log TO quickfix_gateway_runtime;
GRANT USAGE ON SEQUENCE quickfix_gateway.event_log_sequence,
    quickfix_gateway.messages_log_sequence,
    quickfix_gateway.fix_command_intents_intent_sequence_seq TO quickfix_gateway_runtime;
