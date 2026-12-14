SELECT count(*) = 1 AND bool_and(run_id = :'run_id'::uuid
    AND database_name = :'database' AND system_identifier = :'system_identifier')
    AS identity_ok FROM simplematch_bootstrap.identity \gset
\if :identity_ok
\else
    \warn 'PostgreSQL bootstrap identity mismatch'
    SELECT 1 / 0;
\endif
