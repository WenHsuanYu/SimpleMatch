\ir owned-database.sql
-- Native PostgreSQL role provisioning. The caller supplies an owned fresh database.
-- psql -X -q -v ON_ERROR_STOP=1 --single-transaction is required.
SELECT current_setting('shared_preload_libraries') = ''
    AND current_setting('session_preload_libraries') = ''
    AND current_setting('local_preload_libraries') = ''
    AND NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'pgaudit')
    AS logging_safe \gset
\if :logging_safe
\else
    \warn 'Credential provisioning requires the non-instrumented Local database'
    SELECT 1 / 0;
\endif
SET LOCAL log_statement = 'none';
SET LOCAL log_min_duration_statement = -1;
SET LOCAL log_min_duration_sample = -1;
SET LOCAL log_min_error_statement = 'panic';
SET LOCAL log_parameter_max_length = 0;
SET LOCAL log_parameter_max_length_on_error = 0;
SET LOCAL log_transaction_sample_rate = 0;
SET LOCAL password_encryption = 'scram-sha-256';
SELECT to_regclass('simplematch_bootstrap.identity') IS NOT NULL AS installed \gset
\if :installed
    \ir verify-identity.sql
\else
SELECT (SELECT count(*) FROM pg_roles WHERE left(rolname, 3) <> 'pg_') = 1
    AND NOT EXISTS (SELECT FROM pg_namespace
        WHERE left(nspname, 3) <> 'pg_' AND nspname NOT IN ('public', 'information_schema'))
    AS fresh \gset
\if :fresh
\else
    \warn 'Bootstrap requires a fresh Local role and schema boundary'
    SELECT 1 / 0;
\endif
REVOKE ALL ON DATABASE :"database" FROM PUBLIC;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
\getenv password SIMPLEMATCH_PG_RISK_MIGRATOR_PASSWORD
CREATE ROLE risk_service_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO risk_service_migrator;
\getenv password SIMPLEMATCH_PG_RISK_RUNTIME_PASSWORD
CREATE ROLE risk_service_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO risk_service_runtime;
\getenv password SIMPLEMATCH_PG_ACCOUNT_MIGRATOR_PASSWORD
CREATE ROLE account_service_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO account_service_migrator;
\getenv password SIMPLEMATCH_PG_ACCOUNT_RUNTIME_PASSWORD
CREATE ROLE account_service_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO account_service_runtime;
\getenv password SIMPLEMATCH_PG_PERSISTENCE_MIGRATOR_PASSWORD
CREATE ROLE persistence_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO persistence_migrator;
\getenv password SIMPLEMATCH_PG_PERSISTENCE_RUNTIME_PASSWORD
CREATE ROLE persistence_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO persistence_runtime;
\getenv password SIMPLEMATCH_PG_QUERY_MIGRATOR_PASSWORD
CREATE ROLE query_service_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO query_service_migrator;
\getenv password SIMPLEMATCH_PG_QUERY_RUNTIME_PASSWORD
CREATE ROLE query_service_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO query_service_runtime;
\getenv password SIMPLEMATCH_PG_QUICKFIX_MIGRATOR_PASSWORD
CREATE ROLE quickfix_gateway_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO quickfix_gateway_migrator;
\getenv password SIMPLEMATCH_PG_QUICKFIX_RUNTIME_PASSWORD
CREATE ROLE quickfix_gateway_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO quickfix_gateway_runtime;
\getenv password SIMPLEMATCH_PG_UNIFIED_MIGRATOR_PASSWORD
CREATE ROLE unified_market_data_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO unified_market_data_migrator;
\getenv password SIMPLEMATCH_PG_UNIFIED_RUNTIME_PASSWORD
CREATE ROLE unified_market_data_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT NOREPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO unified_market_data_runtime;
\getenv password SIMPLEMATCH_PG_RISK_CDC_PASSWORD
CREATE ROLE risk_service_cdc LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT REPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO risk_service_cdc;
\getenv password SIMPLEMATCH_PG_ACCOUNT_CDC_PASSWORD
CREATE ROLE account_service_cdc LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOBYPASSRLS NOINHERIT REPLICATION PASSWORD :'password';
\unset password
GRANT CONNECT ON DATABASE :"database" TO account_service_cdc;
CREATE SCHEMA risk_service AUTHORIZATION risk_service_migrator;
REVOKE ALL ON SCHEMA risk_service FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE risk_service_migrator REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT USAGE ON SCHEMA risk_service TO risk_service_runtime, risk_service_cdc;
CREATE SCHEMA account_service AUTHORIZATION account_service_migrator;
REVOKE ALL ON SCHEMA account_service FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE account_service_migrator REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT USAGE ON SCHEMA account_service TO account_service_runtime, account_service_cdc;
CREATE SCHEMA persistence AUTHORIZATION persistence_migrator;
REVOKE ALL ON SCHEMA persistence FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE persistence_migrator REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT USAGE ON SCHEMA persistence TO persistence_runtime;
CREATE SCHEMA query_service AUTHORIZATION query_service_migrator;
REVOKE ALL ON SCHEMA query_service FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE query_service_migrator REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT USAGE ON SCHEMA query_service TO query_service_runtime;
CREATE SCHEMA quickfix_gateway AUTHORIZATION quickfix_gateway_migrator;
REVOKE ALL ON SCHEMA quickfix_gateway FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE quickfix_gateway_migrator REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT USAGE ON SCHEMA quickfix_gateway TO quickfix_gateway_runtime;
CREATE SCHEMA unified_market_data AUTHORIZATION unified_market_data_migrator;
REVOKE ALL ON SCHEMA unified_market_data FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE unified_market_data_migrator REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT USAGE ON SCHEMA unified_market_data TO unified_market_data_runtime;
CREATE SCHEMA simplematch_bootstrap;
REVOKE ALL ON SCHEMA simplematch_bootstrap FROM PUBLIC;
CREATE TABLE simplematch_bootstrap.identity (
    run_id uuid PRIMARY KEY,
    database_name text NOT NULL,
    system_identifier text NOT NULL
);
INSERT INTO simplematch_bootstrap.identity
VALUES (:'run_id', :'database', :'system_identifier');
\endif

\ir verify-authority.sql
