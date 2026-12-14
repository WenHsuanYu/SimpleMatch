-- Reject the wrong Local database before Flyway can create schema history.
DO $$
BEGIN
    IF current_database() <> '${database}'
       OR current_setting('cluster_name') <> '${database}'
       OR (SELECT system_identifier::text FROM pg_control_system()) <> '${systemidentifier}'
       OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'Flyway target is not the owned Local PostgreSQL instance';
    END IF;
END
$$;
