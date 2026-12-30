\set VERBOSITY terse
SELECT current_database() = :'database'
   AND (:'database' = 'simplematch_run_' || replace(:'run_id', '-', '')
        OR :'database' = 'simplematch')
   AND current_setting('cluster_name') = :'database'
   AND (SELECT system_identifier::text FROM pg_control_system()) = :'system_identifier'
   AND NOT pg_is_in_recovery()
   AND current_setting('is_superuser') = 'on'
   AND current_user = session_user
   AND (SELECT pg_get_userbyid(datdba) FROM pg_database
        WHERE datname = current_database()) = current_user
   AND EXISTS (SELECT FROM pg_namespace WHERE nspname = 'public'
        AND pg_get_userbyid(nspowner) = 'pg_database_owner')
   AND NOT EXISTS (SELECT FROM pg_depend
        WHERE refclassid = 'pg_namespace'::regclass
          AND refobjid = 'public'::regnamespace)
   AS owned \gset
\if :owned
\else
    \warn 'Not the owned disposable PostgreSQL instance'
    SELECT 1 / 0;
\endif
