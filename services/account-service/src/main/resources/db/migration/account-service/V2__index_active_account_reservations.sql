-- Partial indexes supporting O(log N) cross-day unresolved-reservation checks during
-- order reservation (#383) and account operational readiness checks (#386).
CREATE INDEX idx_account_reservations_active_account_day
    ON account_service.account_reservations (account_id, trading_day)
    WHERE status = 'RESERVATION_STATUS_ACCEPTED';

CREATE INDEX idx_account_reservations_active_day
    ON account_service.account_reservations (trading_day)
    WHERE status = 'RESERVATION_STATUS_ACCEPTED';
