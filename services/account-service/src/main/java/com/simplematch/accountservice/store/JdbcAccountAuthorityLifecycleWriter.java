package com.simplematch.accountservice.store;

import com.simplematch.accountservice.authority.AccountAuthorityLifecycleWriter;
import com.simplematch.accountservice.authority.AccountLifecycleEventEncoder;
import com.simplematch.accountservice.authority.AccountLimit;
import com.simplematch.accountservice.authority.AccountOutboxRepository;
import com.simplematch.accountservice.authority.AccountPosition;
import com.simplematch.accountservice.authority.AccountReservation;
import com.simplematch.accountservice.reservation.ReservationInvariantException;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/** JDBC adapter that persists account-authority lifecycle and idempotency state. */
@Repository
public class JdbcAccountAuthorityLifecycleWriter implements AccountAuthorityLifecycleWriter {
  private final JdbcAuthoritySupport jdbc;
  private final AccountOutboxRepository outbox;
  private final AccountLifecycleEventEncoder eventEncoder;

  /** Creates the lifecycle writer with the Spring-configured JDBC support bean. */
  @Autowired
  JdbcAccountAuthorityLifecycleWriter(
      JdbcAuthoritySupport jdbc,
      AccountOutboxRepository outbox,
      AccountLifecycleEventEncoder eventEncoder) {
    this.jdbc = jdbc;
    this.outbox = outbox;
    this.eventEncoder = eventEncoder;
  }

  /** Creates the lifecycle writer with the service's transaction-participating JDBC template. */
  public JdbcAccountAuthorityLifecycleWriter(
      JdbcTemplate jdbcTemplate,
      AccountOutboxRepository outbox,
      AccountLifecycleEventEncoder eventEncoder) {
    this(new JdbcAuthoritySupport(jdbcTemplate), outbox, eventEncoder);
  }

  @Override
  public void claimReservationRequest(String requestId, long claimedAtUnixMs) {
    final UUID requestUuid = UUID.fromString(requestId);
    jdbc.update(
        "INSERT INTO account_service.reservation_request_locks "
            + "(request_id, created_at_unix_ms) VALUES (?, ?) "
            + "ON CONFLICT (request_id) DO NOTHING",
        requestUuid,
        claimedAtUnixMs);
    jdbc.queryForUpdate(
        "SELECT request_id FROM account_service.reservation_request_locks "
            + "WHERE request_id = ? FOR UPDATE",
        (rows, row) -> rows.getString("request_id"),
        requestUuid);
  }

  @Override
  public void insertLimit(AccountLimit limit) {
    jdbc.update(
        """
                        INSERT INTO account_service.account_limits (
                          account_id, trading_day, currency, limit_total_notional,
                          reserved_notional, utilized_notional, available_notional, version, updated_at_unix_ms)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        limit.accountIdentity().value(),
        limit.tradingDay(),
        limit.currency(),
        limit.limitTotalNotional(),
        limit.reservedNotional(),
        limit.utilizedNotional(),
        limit.availableNotional(),
        limit.version(),
        limit.updatedAtUnixMs());
    outbox.insert(eventEncoder.encodeCapacity(limit));
  }

  @Override
  public boolean insertLimitIfAbsent(AccountLimit limit) {
    final int inserted =
        jdbc.update(
            """
                        INSERT INTO account_service.account_limits (
                          account_id, trading_day, currency, limit_total_notional,
                          reserved_notional, utilized_notional, available_notional, version, updated_at_unix_ms)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (account_id, trading_day) DO NOTHING
            """,
            limit.accountIdentity().value(),
            limit.tradingDay(),
            limit.currency(),
            limit.limitTotalNotional(),
            limit.reservedNotional(),
            limit.utilizedNotional(),
            limit.availableNotional(),
            limit.version(),
            limit.updatedAtUnixMs());
    if (inserted == 1) {
      outbox.insert(eventEncoder.encodeCapacity(limit));
      return true;
    }
    return false;
  }

  @Override
  public void insertPosition(AccountPosition position) {
    jdbc.update(
        """
                        INSERT INTO account_service.account_positions (
                          account_id, symbol, long_qty, short_qty, reserved_long_qty, reserved_short_qty,
                          version, updated_at_unix_ms)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        position.accountIdentity().value(),
        position.symbol(),
        position.longQuantity(),
        position.shortQuantity(),
        position.reservedLongQuantity(),
        position.reservedShortQuantity(),
        position.version(),
        position.updatedAtUnixMs());
  }

  @Override
  public boolean insertPositionIfAbsent(AccountPosition position) {
    return jdbc.update(
            """
                        INSERT INTO account_service.account_positions (
                          account_id, symbol, long_qty, short_qty, reserved_long_qty, reserved_short_qty,
                          version, updated_at_unix_ms)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (account_id, symbol) DO NOTHING
            """,
            position.accountIdentity().value(),
            position.symbol(),
            position.longQuantity(),
            position.shortQuantity(),
            position.reservedLongQuantity(),
            position.reservedShortQuantity(),
            position.version(),
            position.updatedAtUnixMs())
        == 1;
  }

  @Override
  public void insertReservation(AccountReservation reservation) {
    jdbc.update(
        """
                        INSERT INTO account_service.account_reservations (
                          request_id, order_id, account_id, trading_day, symbol, venue_mic, side, quantity, limit_price,
                          reserved_notional, status, reason_code, reason_text, created_at_unix_ms, updated_at_unix_ms,
                          remaining_quantity, filled_quantity, version)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        reservation.identity().requestId().value(),
        reservation.identity().orderId().value(),
        reservation.accountIdentity().value(),
        reservation.tradingDay(),
        reservation.symbol(),
        reservation.venueMic(),
        reservation.side().wireName(),
        reservation.quantity(),
        reservation.limitPrice(),
        reservation.reservedNotional(),
        reservation.status().name(),
        reservation.reasonCode(),
        reservation.reasonText(),
        reservation.createdAtUnixMs(),
        reservation.updatedAtUnixMs(),
        reservation.remainingQuantity(),
        reservation.filledQuantity(),
        reservation.version());
    outbox.insert(
        eventEncoder.encodeReservation(
            reservation, reservation.reasonCode(), reservation.updatedAtUnixMs()));
  }

  @Override
  public void updateLimit(AccountLimit limit, long expectedVersion) {
    updateExactlyOne(
        "UPDATE account_service.account_limits SET limit_total_notional = ?, "
            + "reserved_notional = ?, utilized_notional = ?, "
            + "available_notional = ?, version = ?, updated_at_unix_ms = ? "
            + "WHERE account_id = ? "
            + "AND trading_day = ? AND version = ?",
        limit.limitTotalNotional(),
        limit.reservedNotional(),
        limit.utilizedNotional(),
        limit.availableNotional(),
        limit.version(),
        limit.updatedAtUnixMs(),
        limit.accountIdentity().value(),
        limit.tradingDay(),
        expectedVersion);
    outbox.insert(eventEncoder.encodeCapacity(limit));
  }

  @Override
  public void updatePosition(AccountPosition position, long expectedVersion) {
    updateExactlyOne(
        "UPDATE account_service.account_positions SET long_qty = ?, short_qty = ?, "
            + "reserved_long_qty = ?, reserved_short_qty = ?, version = ?, updated_at_unix_ms = ? "
            + "WHERE account_id = ? AND symbol = ? AND version = ?",
        position.longQuantity(),
        position.shortQuantity(),
        position.reservedLongQuantity(),
        position.reservedShortQuantity(),
        position.version(),
        position.updatedAtUnixMs(),
        position.accountIdentity().value(),
        position.symbol(),
        expectedVersion);
  }

  @Override
  public void updateReservation(AccountReservation reservation, long expectedVersion) {
    updateExactlyOne(
        "UPDATE account_service.account_reservations "
            + "SET remaining_quantity = ?, filled_quantity = ?, reserved_notional = ?, status = ?, "
            + "reason_code = ?, reason_text = ?, version = ?, updated_at_unix_ms = ? "
            + "WHERE request_id = ? AND version = ?",
        reservation.remainingQuantity(),
        reservation.filledQuantity(),
        reservation.reservedNotional(),
        reservation.status().name(),
        reservation.reasonCode(),
        reservation.reasonText(),
        reservation.version(),
        reservation.updatedAtUnixMs(),
        reservation.identity().requestId().value(),
        expectedVersion);
    outbox.insert(
        eventEncoder.encodeReservation(
            reservation, reservation.reasonCode(), reservation.updatedAtUnixMs()));
  }

  private void updateExactlyOne(String sql, Object... arguments) {
    if (jdbc.update(sql, arguments) != 1) {
      throw new ReservationInvariantException(
          "account authority optimistic version conflict");
    }
  }
}
