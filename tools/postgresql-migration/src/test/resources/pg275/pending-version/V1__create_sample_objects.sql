CREATE TABLE risk_service.sample_event
(
    id BIGINT PRIMARY KEY,
    payload TEXT NOT NULL
);

CREATE SEQUENCE risk_service.sample_sequence;

CREATE TABLE risk_service.sample_identity
(
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payload TEXT NOT NULL
);

CREATE FUNCTION risk_service.sample_marker()
RETURNS INTEGER
LANGUAGE SQL
AS $$ SELECT 7 $$;
