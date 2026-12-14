SELECT current_user = :'role' AND session_user = :'role'
   AND current_database() = :'database'
   AND (SELECT system_identifier::text FROM pg_control_system()) = :'system_identifier'
   AND current_setting('is_superuser') = 'off'
   AND has_table_privilege(current_user, :'schema' || '.outbox', 'SELECT')
   AND NOT has_table_privilege(current_user, :'schema' || '.outbox', 'INSERT, UPDATE, DELETE, TRUNCATE')
   AS login_ok \gset
\if :login_ok
    SELECT 1 FROM :"schema".outbox LIMIT 0;
\else
    \warn 'Critical CDC login or Outbox authorization mismatch'
    SELECT 1 / 0;
\endif
