-- The schema migrator owns DDL. Risk's authenticated application role must not
-- own its Outbox or inherit the migrator's DDL authority. Provision its login
-- password separately; never place credentials in versioned migration history.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'risk_service_runtime') THEN
        CREATE ROLE risk_service_runtime LOGIN NOINHERIT NOSUPERUSER NOCREATEDB
            NOCREATEROLE NOREPLICATION NOBYPASSRLS;
    END IF;

    IF EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'risk_service_runtime'
          AND (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication
              OR rolbypassrls OR rolinherit OR NOT rolcanlogin)
    ) OR EXISTS (
        SELECT 1 FROM pg_auth_members m
        JOIN pg_roles r ON r.oid = m.member
        WHERE r.rolname = 'risk_service_runtime'
    ) OR EXISTS (
        SELECT 1 FROM pg_namespace n
        WHERE n.nspname = 'risk_service'
          AND n.nspowner = (SELECT oid FROM pg_roles WHERE rolname = 'risk_service_runtime')
    ) OR EXISTS (
        SELECT 1 FROM pg_class c
        WHERE c.relnamespace = 'risk_service'::regnamespace
          AND c.relowner = (SELECT oid FROM pg_roles WHERE rolname = 'risk_service_runtime')
    ) OR EXISTS (
        SELECT 1 FROM pg_database d
        WHERE d.datname = current_database()
          AND d.datdba = (SELECT oid FROM pg_roles WHERE rolname = 'risk_service_runtime')
    ) OR has_schema_privilege('risk_service_runtime', 'risk_service', 'CREATE'
    ) OR has_database_privilege('risk_service_runtime', current_database(), 'CREATE'
    ) THEN
        RAISE EXCEPTION 'risk_service_runtime must not have schema ownership, CREATE or inherited privileges';
    END IF;
END
$$;

-- Do not remove unrelated readers' existing USAGE grants. Only CREATE
-- authority and the source Outbox's public DML need a global restriction.
REVOKE CREATE ON SCHEMA risk_service FROM PUBLIC;
REVOKE ALL ON SCHEMA risk_service FROM risk_service_runtime;
GRANT USAGE ON SCHEMA risk_service TO risk_service_runtime;

-- Preserve unrelated historical table grants. A reused Runtime role must not
-- retain prior broad grants, and PUBLIC cannot restore Outbox write authority.
REVOKE ALL ON TABLE risk_service.outbox FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA risk_service FROM risk_service_runtime;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA risk_service FROM risk_service_runtime;

GRANT SELECT, INSERT ON risk_service.outbox TO risk_service_runtime;
GRANT SELECT, INSERT, UPDATE ON risk_service.admission_journal TO risk_service_runtime;
GRANT SELECT, INSERT ON risk_service.cdc_delivery_observation TO risk_service_runtime;
GRANT SELECT, UPDATE ON risk_service.cdc_delivery_lag TO risk_service_runtime;
GRANT SELECT, INSERT ON risk_service.local_resilience_marker TO risk_service_runtime;
GRANT EXECUTE ON FUNCTION risk_service.cdc_outbox_envelope_sha256(risk_service.outbox)
    TO risk_service_runtime;

-- Outbox UPDATE, DELETE, TRUNCATE and schema DDL remain the explicit authority
-- of the owner, not the Risk runtime. The V16 observation triggers are separate.
