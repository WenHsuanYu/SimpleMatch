ALTER TABLE risk_service.admission_journal
    DROP CONSTRAINT ck_admission_routing_partition,
    ADD CONSTRAINT ck_admission_routing_partition CHECK (routing_partition BETWEEN 0 AND 14);
