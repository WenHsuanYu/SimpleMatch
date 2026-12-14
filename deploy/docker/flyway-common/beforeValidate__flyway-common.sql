-- Reject unauthorized migration before Flyway can create schema history.
DO $$
BEGIN
    IF session_user <> current_user
       OR current_user::text <> current_schema() || '_migrator'
       OR current_setting('is_superuser') <> 'off' THEN
        RAISE EXCEPTION 'Flyway requires the dedicated schema migrator';
    END IF;
END
$$;
