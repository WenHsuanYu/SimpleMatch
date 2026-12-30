\ir owned-database.sql
\ir verify-identity.sql
SELECT NOT EXISTS (SELECT FROM pg_publication) AS fresh \gset
\if :fresh
GRANT SELECT ON TABLE risk_service.outbox TO risk_service_cdc;
GRANT SELECT ON TABLE account_service.outbox TO account_service_cdc;
CREATE PUBLICATION dbz_risk_service_outbox FOR TABLE risk_service.outbox WITH (publish = 'insert');
CREATE PUBLICATION dbz_account_service_outbox FOR TABLE account_service.outbox WITH (publish = 'insert');
\endif
\ir publication-readiness.sql
