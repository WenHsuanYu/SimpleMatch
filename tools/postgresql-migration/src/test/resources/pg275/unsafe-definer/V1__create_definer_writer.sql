CREATE TABLE risk_service.private_event (id BIGINT PRIMARY KEY, payload TEXT NOT NULL);
INSERT INTO risk_service.private_event VALUES (1, 'initial');
CREATE FUNCTION risk_service.definer_writer() RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, risk_service
AS $$ BEGIN UPDATE risk_service.private_event SET payload = 'modified' WHERE id = 1;
RETURN 1; END $$;
