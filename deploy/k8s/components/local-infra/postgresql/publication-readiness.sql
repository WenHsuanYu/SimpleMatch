\ir owned-database.sql
\ir verify-identity.sql
\ir verify-authority.sql
-- Refuse missing, broad or filtered publications rather than repairing or resetting CDC state.
SELECT (SELECT count(*) FROM pg_publication) = 2
   AND (SELECT count(*) FROM pg_publication p
        JOIN pg_publication_rel pr ON pr.prpubid = p.oid
        WHERE ((p.pubname = 'dbz_risk_service_outbox' AND pr.prrelid = 'risk_service.outbox'::regclass)
            OR (p.pubname = 'dbz_account_service_outbox' AND pr.prrelid = 'account_service.outbox'::regclass))
          AND p.pubinsert AND NOT p.pubupdate AND NOT p.pubdelete AND NOT p.pubtruncate
          AND p.pubowner = (SELECT oid FROM pg_roles WHERE rolname = current_user)
          AND NOT p.puballtables AND NOT p.pubviaroot
          AND pr.prattrs IS NULL AND pr.prqual IS NULL) = 2
   AND (SELECT count(*) FROM pg_publication_rel) = 2
   AND NOT EXISTS (SELECT FROM pg_publication_namespace)
   AND NOT EXISTS (SELECT FROM pg_replication_slots
       WHERE slot_name IN ('risk_service_outbox','account_service_outbox')
       AND (slot_type <> 'logical' OR plugin <> 'pgoutput' OR database <> :'database' OR temporary))
   AS publications_ok \gset
\if :publications_ok
\else
    \warn 'Critical CDC publication or slot identity mismatch'
    SELECT 1 / 0;
\endif

-- A CDC login may read only its own Outbox; column grants also confer authority.
WITH cdc(role_name, outbox) AS (
    VALUES ('risk_service_cdc', 'risk_service.outbox'::regclass),
           ('account_service_cdc', 'account_service.outbox'::regclass)
)
SELECT NOT EXISTS (
    SELECT FROM cdc CROSS JOIN pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE left(n.nspname, 3) <> 'pg_' AND n.nspname <> 'information_schema'
      AND CASE WHEN c.relkind IN ('r', 'p', 'v', 'm', 'f') THEN
        has_table_privilege(cdc.role_name, c.oid, 'SELECT') <> (c.oid = cdc.outbox)
        OR (c.oid <> cdc.outbox AND has_any_column_privilege(cdc.role_name, c.oid, 'SELECT'))
        OR has_any_column_privilege(cdc.role_name, c.oid, 'INSERT, UPDATE, REFERENCES')
        OR has_table_privilege(cdc.role_name, c.oid, 'DELETE, TRUNCATE, TRIGGER, MAINTAIN')
        OR has_table_privilege(cdc.role_name, c.oid, 'SELECT WITH GRANT OPTION')
      WHEN c.relkind = 'S' THEN
        has_sequence_privilege(cdc.role_name, c.oid, 'USAGE, SELECT, UPDATE')
      ELSE false END
) AND NOT EXISTS (
    SELECT FROM cdc CROSS JOIN pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE left(n.nspname, 3) <> 'pg_' AND n.nspname <> 'information_schema'
      AND has_function_privilege(cdc.role_name, p.oid, 'EXECUTE')
) AS cdc_authority_ok \gset
\if :cdc_authority_ok
\else
    \warn 'Critical CDC privilege exceeds its Outbox SELECT boundary'
    SELECT 1 / 0;
\endif
