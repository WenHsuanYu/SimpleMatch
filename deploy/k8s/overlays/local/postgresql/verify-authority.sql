-- Enforce the six owned schemas and fourteen service roles, not a generic ACL inventory.
WITH owners(schema_name) AS (
    VALUES ('risk_service'), ('account_service'), ('persistence'),
           ('query_service'), ('quickfix_gateway'), ('unified_market_data')
), expected AS (
    SELECT schema_name, schema_name || '_migrator' AS role_name, true AS migrator
    FROM owners
    UNION ALL
    SELECT schema_name, schema_name || '_runtime', false FROM owners
    UNION ALL
    SELECT schema_name, schema_name || '_cdc', false FROM owners
    WHERE schema_name IN ('risk_service', 'account_service')
), principals AS (
    SELECT e.*, r.oid, r.rolcanlogin, r.rolsuper, r.rolcreatedb, r.rolcreaterole,
           r.rolbypassrls, r.rolinherit, r.rolreplication, r.rolpassword
    FROM expected e JOIN pg_authid r ON r.rolname = e.role_name
)
SELECT (SELECT count(*) FROM principals) = 14
    AND (SELECT count(*) FROM pg_roles WHERE left(rolname, 3) <> 'pg_') = 15
    AND NOT EXISTS (
        SELECT FROM principals p
        WHERE NOT p.rolcanlogin OR p.rolsuper OR p.rolcreatedb OR p.rolcreaterole
            OR p.rolbypassrls OR p.rolinherit
            OR p.rolpassword IS NULL OR p.rolpassword NOT LIKE 'SCRAM-SHA-256$%'
            OR p.rolreplication <> (p.role_name IN ('risk_service_cdc', 'account_service_cdc'))
            OR NOT has_database_privilege(p.oid, current_database(), 'CONNECT')
            OR has_database_privilege(p.oid, current_database(), 'CREATE, TEMPORARY')
    )
    AND NOT EXISTS (
        SELECT FROM pg_auth_members m JOIN principals p ON m.member = p.oid OR m.roleid = p.oid
    )
    AND NOT EXISTS (
        SELECT FROM pg_database d CROSS JOIN LATERAL aclexplode(d.datacl) a
        WHERE d.datname = current_database() AND a.grantee <> d.datdba
          AND (a.is_grantable OR a.privilege_type <> 'CONNECT'
              OR a.grantee NOT IN (SELECT oid FROM principals))
    )
    AND NOT EXISTS (
        SELECT FROM pg_namespace n
        WHERE left(n.nspname, 3) <> 'pg_' AND n.nspname <> 'information_schema'
          AND n.nspname NOT IN ('public', 'simplematch_bootstrap')
          AND n.nspname NOT IN (SELECT schema_name FROM owners)
    )
    AND NOT EXISTS (
        SELECT FROM owners o LEFT JOIN pg_namespace n ON n.nspname = o.schema_name
        WHERE n.oid IS NULL OR pg_get_userbyid(n.nspowner) <> o.schema_name || '_migrator'
    )
    AND NOT EXISTS (
        SELECT FROM pg_namespace n
        WHERE (n.nspname = 'public' AND pg_get_userbyid(n.nspowner) <> 'pg_database_owner')
           OR (n.nspname = 'simplematch_bootstrap' AND pg_get_userbyid(n.nspowner) <> current_user)
    )
    AND NOT EXISTS (
        SELECT FROM principals p CROSS JOIN pg_namespace n
        WHERE left(n.nspname, 3) <> 'pg_' AND n.nspname <> 'information_schema'
          AND (has_schema_privilege(p.oid, n.oid, 'USAGE') <> (n.nspname = p.schema_name)
            OR has_schema_privilege(p.oid, n.oid, 'CREATE') <>
                (n.nspname = p.schema_name AND p.migrator))
    )
    AND NOT EXISTS (
        SELECT FROM pg_namespace n CROSS JOIN LATERAL aclexplode(n.nspacl) a
        WHERE left(n.nspname, 3) <> 'pg_' AND n.nspname <> 'information_schema'
          AND a.grantee <> n.nspowner
          AND (a.is_grantable OR a.privilege_type <> 'USAGE'
            OR NOT EXISTS (SELECT FROM principals p WHERE p.oid = a.grantee
                AND p.schema_name = n.nspname AND NOT p.migrator))
    )
    -- Owner migrations explicitly grant access; never inherit grants on future objects.
    AND NOT EXISTS (
        SELECT FROM principals p JOIN pg_default_acl d ON d.defaclrole = p.oid
        CROSS JOIN LATERAL aclexplode(d.defaclacl) a
        WHERE a.grantee <> p.oid
    )
    -- An absent global function ACL restores PostgreSQL's default PUBLIC EXECUTE.
    AND NOT EXISTS (
        SELECT FROM principals p LEFT JOIN pg_default_acl d ON d.defaclrole = p.oid
            AND d.defaclnamespace = 0 AND d.defaclobjtype = 'f'
        CROSS JOIN LATERAL aclexplode(COALESCE(d.defaclacl, acldefault('f', p.oid))) a
        WHERE p.migrator AND a.grantee <> p.oid
    ) AS authority_ok \gset
\if :authority_ok
\else
    \warn 'Unsafe Local PostgreSQL role, database or schema authority'
    SELECT 1 / 0;
\endif
