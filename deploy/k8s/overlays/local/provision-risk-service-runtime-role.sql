-- Local-only psql bootstrap, invoked AFTER Risk Flyway V17 creates this role.
-- Read a freshly generated password from a run-owned Kubernetes Secret.
-- The psql client does not echo its value; review server-side SQL/audit logging
-- separately, because ALTER ROLE transmits a literal password in the query.
\getenv risk_runtime_password RISK_RUNTIME_PASSWORD
SELECT 1 / CASE WHEN length(:'risk_runtime_password') >= 16 THEN 1 ELSE 0 END
    AS runtime_password_is_present;
SELECT format('ALTER ROLE risk_service_runtime PASSWORD %L', :'risk_runtime_password') \gexec
