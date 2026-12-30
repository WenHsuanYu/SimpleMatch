CREATE TABLE quickfix_gateway.fix_protocol_session_day
(
    singleton                  BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    trading_day                DATE    NOT NULL,
    initialized_at_unix_ms     BIGINT  NOT NULL,
    close_requested_at_unix_ms BIGINT,
    CONSTRAINT ck_qfg_protocol_session_day_initialized_at CHECK (initialized_at_unix_ms >= 0),
    CONSTRAINT ck_qfg_protocol_session_day_close_requested CHECK (
        close_requested_at_unix_ms IS NULL OR close_requested_at_unix_ms >= 0
    )
);

REVOKE ALL ON quickfix_gateway.fix_protocol_session_day FROM PUBLIC, quickfix_gateway_runtime;
GRANT SELECT, INSERT, UPDATE ON quickfix_gateway.fix_protocol_session_day
    TO quickfix_gateway_runtime;
