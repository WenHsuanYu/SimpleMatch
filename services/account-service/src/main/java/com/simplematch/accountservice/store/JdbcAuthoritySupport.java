package com.simplematch.accountservice.store;

import com.simplematch.accountservice.authority.RequestId;
import com.simplematch.accountservice.authority.OrderId;
import com.simplematch.accountservice.authority.AccountId;
import com.simplematch.accountservice.authority.AccountLimit;
import com.simplematch.accountservice.authority.AccountLimitIdentity;
import com.simplematch.accountservice.authority.AccountLimitLedger;
import com.simplematch.accountservice.authority.AccountLimitRevision;
import com.simplematch.accountservice.authority.AccountPosition;
import com.simplematch.accountservice.authority.AccountPositionIdentity;
import com.simplematch.accountservice.authority.AccountPositionInventory;
import com.simplematch.accountservice.authority.AccountPositionRevision;
import com.simplematch.accountservice.authority.AccountReservation;
import com.simplematch.accountservice.authority.ReservationAllocation;
import com.simplematch.accountservice.authority.ReservationLifecycle;
import com.simplematch.accountservice.authority.ReservationOutcome;
import com.simplematch.accountservice.authority.ReservationOwnership;
import com.simplematch.accountservice.authority.ReservationRevision;
import com.simplematch.accountservice.authority.ReservationStatus;
import com.simplematch.accountservice.config.AccountServiceProperties;
import com.simplematch.accountservice.reservation.ReservationIdentity;
import com.simplematch.accountservice.reservation.ReservationTerms;
import com.simplematch.accountservice.authority.OrderSide;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Shared JDBC mechanics for the account-authority reader and lifecycle-writer adapters. */
@Component
final class JdbcAuthoritySupport {
  static final RowMapper<AccountLimit> LIMIT_MAPPER =
      (rs, row) ->
          new AccountLimit(
              new AccountLimitIdentity(
                  accountId(rs),
                  rs.getObject("trading_day", LocalDate.class),
                  rs.getString("currency")),
              new AccountLimitLedger(
                  rs.getBigDecimal("limit_total_notional"),
                  rs.getBigDecimal("reserved_notional"),
                  rs.getBigDecimal("utilized_notional"),
                  rs.getBigDecimal("available_notional")),
              new AccountLimitRevision(rs.getLong("version"), rs.getLong("updated_at_unix_ms")));
  static final RowMapper<AccountPosition> POSITION_MAPPER =
      (rs, row) ->
          new AccountPosition(
              new AccountPositionIdentity(accountId(rs), rs.getString("symbol")),
              new AccountPositionInventory(
                  rs.getLong("long_qty"),
                  rs.getLong("short_qty"),
                  rs.getLong("reserved_long_qty"),
                  rs.getLong("reserved_short_qty")),
              new AccountPositionRevision(rs.getLong("version"), rs.getLong("updated_at_unix_ms")));
  static final RowMapper<AccountReservation> RESERVATION_MAPPER =
      (rs, row) -> reservation(rs);

  private static AccountId accountId(ResultSet rs) throws SQLException {
    return new AccountId(rs.getObject("account_id", UUID.class));
  }

  private static AccountReservation reservation(ResultSet rs) throws SQLException {
    return new AccountReservation(
        new ReservationIdentity(
            new RequestId(rs.getObject("request_id", UUID.class)),
            new OrderId(rs.getObject("order_id", UUID.class))),
        new ReservationOwnership(accountId(rs)),
        new ReservationTerms(
            new ReservationTerms.InstrumentSymbol(rs.getString("symbol")),
            new ReservationTerms.VenueMic(rs.getString("venue_mic")),
            OrderSide.fromWireName(rs.getString("side")),
            new ReservationTerms.ReservationQuantity(rs.getLong("quantity")),
            new ReservationTerms.LimitPrice(rs.getBigDecimal("limit_price"))),
        rs.getObject("trading_day", LocalDate.class),
        new ReservationLifecycle(
            new ReservationAllocation(
                rs.getLong("remaining_quantity"),
                rs.getLong("filled_quantity"),
                rs.getBigDecimal("reserved_notional")),
            new ReservationOutcome(
                ReservationStatus.valueOf(rs.getString("status")),
                rs.getString("reason_code"),
                rs.getString("reason_text")),
            new ReservationRevision(
                rs.getLong("version"),
                rs.getLong("created_at_unix_ms"),
                rs.getLong("updated_at_unix_ms"))));
  }

  private final JdbcClient jdbcClient;
  private final int lockQueryTimeoutSeconds;

  @Autowired
  JdbcAuthoritySupport(
      JdbcTemplate jdbcTemplate, AccountServiceProperties properties) {
    this(jdbcTemplate, properties.lockQueryTimeoutSeconds());
  }

  JdbcAuthoritySupport(JdbcTemplate jdbcTemplate) {
    this(jdbcTemplate, AccountServiceProperties.DEFAULT_LOCK_QUERY_TIMEOUT_SECONDS);
  }

  private JdbcAuthoritySupport(JdbcTemplate jdbcTemplate, int lockQueryTimeoutSeconds) {
    this.jdbcClient = JdbcClient.create(jdbcTemplate);
    this.lockQueryTimeoutSeconds = lockQueryTimeoutSeconds;
  }

  <T> Optional<T> queryFirst(String sql, RowMapper<T> mapper, Object... arguments) {
    return jdbcClient.sql(sql).params(arguments).query(mapper).optional();
  }

  <T> List<T> query(String sql, RowMapper<T> mapper, Object... arguments) {
    return jdbcClient.sql(sql).params(arguments).query(mapper).list();
  }

  <T> Optional<T> queryForUpdate(String sql, RowMapper<T> mapper, Object... arguments) {
    return jdbcClient
        .sql(sql)
        .params(arguments)
        .withQueryTimeout(lockQueryTimeoutSeconds)
        .query(mapper)
        .optional();
  }

  int update(String sql, Object... arguments) {
    return jdbcClient.sql(sql).params(arguments).update();
  }

  String reservationSelect() {
    return
        """
                SELECT request_id, order_id, account_id, trading_day, symbol, venue_mic, side, quantity, limit_price,
                  reserved_notional, status, reason_code, reason_text, created_at_unix_ms, updated_at_unix_ms,
                  remaining_quantity, filled_quantity, version
                FROM account_service.account_reservations
        """;
  }
}
