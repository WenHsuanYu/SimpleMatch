package com.simplematch.accountservice.store;

import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.authority.AccountLimit;
import com.simplematch.accountservice.authority.AccountPosition;
import com.simplematch.accountservice.authority.AccountReservation;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/** JDBC adapter that reads authoritative account state for account-service use cases. */
@Repository
public class JdbcAccountAuthorityReader implements AccountAuthorityReader {
  private final JdbcAuthoritySupport jdbc;

  /** Creates the reader with the Spring-configured JDBC support bean. */
  @Autowired
  JdbcAccountAuthorityReader(JdbcAuthoritySupport jdbc) {
    this.jdbc = jdbc;
  }

  /** Creates the reader with the service's transaction-participating JDBC template. */
  public JdbcAccountAuthorityReader(JdbcTemplate jdbcTemplate) {
    this(new JdbcAuthoritySupport(jdbcTemplate));
  }

  @Override
  public Optional<AccountLimit> findLimitForUpdate(AccountId accountId, LocalDate tradingDay) {
    return jdbc.queryForUpdate(
        """
                        SELECT account_id, trading_day, currency, limit_total_notional, reserved_notional,
                          utilized_notional, available_notional, version, updated_at_unix_ms
                        FROM account_service.account_limits
                        WHERE account_id = ? AND trading_day = ?
                        FOR UPDATE
        """,
        JdbcAuthoritySupport.LIMIT_MAPPER,
        accountId.value(),
        tradingDay);
  }

  @Override
  public Optional<AccountLimit> findLimit(AccountId accountId, LocalDate tradingDay) {
    return jdbc.queryFirst(
        """
                        SELECT account_id, trading_day, currency, limit_total_notional, reserved_notional,
                          utilized_notional, available_notional, version, updated_at_unix_ms
                        FROM account_service.account_limits
                        WHERE account_id = ? AND trading_day = ?
        """,
        JdbcAuthoritySupport.LIMIT_MAPPER,
        accountId.value(),
        tradingDay);
  }

  @Override
  public Optional<AccountLimit> findLatestPriorLimit(AccountId accountId, LocalDate tradingDay) {
    return jdbc.queryFirst(
        """
                        SELECT account_id, trading_day, currency, limit_total_notional, reserved_notional,
                          utilized_notional, available_notional, version, updated_at_unix_ms
                        FROM account_service.account_limits
                        WHERE account_id = ? AND trading_day < ?
                        ORDER BY trading_day DESC
                        LIMIT 1
        """,
        JdbcAuthoritySupport.LIMIT_MAPPER,
        accountId.value(),
        tradingDay);
  }

  @Override
  public List<AccountLimit> findLatestPriorLimitsMissingForDay(LocalDate tradingDay) {
    return jdbc.query(
        """
                        SELECT DISTINCT ON (prior.account_id)
                          prior.account_id, prior.trading_day, prior.currency,
                          prior.limit_total_notional, prior.reserved_notional,
                          prior.utilized_notional, prior.available_notional,
                          prior.version, prior.updated_at_unix_ms
                        FROM account_service.account_limits prior
                        WHERE prior.trading_day < ?
                          AND NOT EXISTS (
                            SELECT 1 FROM account_service.account_limits cur
                            WHERE cur.account_id = prior.account_id AND cur.trading_day = ?
                          )
                        ORDER BY prior.account_id, prior.trading_day DESC
        """,
        JdbcAuthoritySupport.LIMIT_MAPPER,
        tradingDay,
        tradingDay);
  }

  @Override
  public boolean hasUnresolvedCrossDayReservations(AccountId accountId, LocalDate tradingDay) {
    return jdbc.queryFirst(
            """
                        SELECT TRUE
                        FROM account_service.account_reservations
                        WHERE account_id = ? AND trading_day <> ?
                          AND status = 'RESERVATION_STATUS_ACCEPTED'
                        LIMIT 1
            """,
            (rows, rowNum) -> rows.getBoolean(1),
            accountId.value(),
            tradingDay)
        .orElse(false);
  }

  @Override
  public boolean hasNewerDayReservation(AccountId accountId, LocalDate tradingDay) {
    return jdbc.queryFirst(
            """
                        SELECT TRUE
                        FROM account_service.account_reservations
                        WHERE account_id = ? AND trading_day > ?
                        LIMIT 1
            """,
            (rows, rowNum) -> rows.getBoolean(1),
            accountId.value(),
            tradingDay)
        .orElse(false);
  }

  @Override
  public boolean hasReservedPositionQuantity(AccountId accountId) {
    return jdbc.queryFirst(
            """
                        SELECT TRUE
                        FROM account_service.account_positions
                        WHERE account_id = ?
                          AND (reserved_long_qty > 0 OR reserved_short_qty > 0)
                        LIMIT 1
            """,
            (rows, rowNum) -> rows.getBoolean(1),
            accountId.value())
        .orElse(false);
  }

  @Override
  public boolean hasUnsafeAccountState(LocalDate activeTradingDay) {
    final boolean unresolvedCrossDay =
        jdbc.queryFirst(
                """
                        SELECT TRUE
                        FROM account_service.account_reservations
                        WHERE trading_day <> ?
                          AND status = 'RESERVATION_STATUS_ACCEPTED'
                        LIMIT 1
                """,
                (rows, rowNum) -> rows.getBoolean(1),
                activeTradingDay)
            .orElse(false);
    if (unresolvedCrossDay) {
      return true;
    }
    return jdbc.queryFirst(
            """
                        SELECT TRUE
                        FROM account_service.account_positions p
                        WHERE (p.reserved_long_qty > 0 OR p.reserved_short_qty > 0)
                          AND NOT EXISTS (
                            SELECT 1 FROM account_service.account_reservations r
                            WHERE r.account_id = p.account_id
                              AND r.symbol = p.symbol
                              AND r.trading_day = ?
                              AND r.status = 'RESERVATION_STATUS_ACCEPTED'
                          )
                        LIMIT 1
            """,
            (rows, rowNum) -> rows.getBoolean(1),
            activeTradingDay)
        .orElse(false);
  }

  @Override
  public Optional<AccountPosition> findPositionForUpdate(AccountId accountId, String symbol) {
    return jdbc.queryForUpdate(
        """
                        SELECT account_id, symbol, long_qty, short_qty, reserved_long_qty, reserved_short_qty,
                          version, updated_at_unix_ms
                        FROM account_service.account_positions
                        WHERE account_id = ? AND symbol = ?
                        FOR UPDATE
        """,
        JdbcAuthoritySupport.POSITION_MAPPER,
        accountId.value(),
        symbol);
  }

  @Override
  public List<AccountPosition> findPositions(AccountId accountId) {
    return jdbc.query(
        """
                        SELECT account_id, symbol, long_qty, short_qty, reserved_long_qty, reserved_short_qty,
                          version, updated_at_unix_ms
                        FROM account_service.account_positions
                        WHERE account_id = ? ORDER BY symbol
        """,
        JdbcAuthoritySupport.POSITION_MAPPER,
        accountId.value());
  }

  @Override
  public Optional<AccountReservation> findReservationByRequestId(String requestId) {
    return jdbc.queryFirst(
        jdbc.reservationSelect() + " WHERE request_id = ?",
        JdbcAuthoritySupport.RESERVATION_MAPPER,
        UUID.fromString(requestId));
  }

  @Override
  public Optional<AccountReservation> findReservationByOrderId(String orderId) {
    return jdbc.queryFirst(
        jdbc.reservationSelect() + " WHERE order_id = ?",
        JdbcAuthoritySupport.RESERVATION_MAPPER,
        UUID.fromString(orderId));
  }

  @Override
  public Optional<AccountReservation> findReservationForUpdate(String requestId) {
    return jdbc.queryForUpdate(
        jdbc.reservationSelect() + " WHERE request_id = ? FOR UPDATE",
        JdbcAuthoritySupport.RESERVATION_MAPPER,
        UUID.fromString(requestId));
  }
}
