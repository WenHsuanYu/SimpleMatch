package com.simplematch.quickfixgateway.fix;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.FieldNotFound;
import quickfix.Message;
import quickfix.field.OrigSendingTime;
import quickfix.field.PossDupFlag;
import quickfix.field.PossResend;
import quickfix.field.TransactTime;

/**
 * Scopes QuickFIX/J's PostgreSQL session and resend tables to one approved trading day and
 * persists interrupted close-day state across same-day Gateway restarts (#381, #384).
 */
public final class DailyFixSessionBoundary {
  static final FixInboundValidationFailure STALE_PRIOR_SESSION_RESEND =
      new FixInboundValidationFailure(
          "STALE_PRIOR_SESSION_RESEND",
          "FIX resend originated before the active trading session");

  private final JdbcClient jdbcClient;
  private final TransactionTemplate transactions;
  private final LocalDate tradingDay;
  private final Clock clock;
  private final AtomicReference<Instant> activeInitializedAt = new AtomicReference<>();

  /** Creates a trading-day protocol session boundary over the gateway's JDBC store. */
  public DailyFixSessionBoundary(
      JdbcTemplate jdbc,
      TransactionTemplate transactions,
      LocalDate tradingDay,
      Clock clock) {
    this.jdbcClient = JdbcClient.create(Objects.requireNonNull(jdbc, "jdbc"));
    this.transactions = Objects.requireNonNull(transactions, "transactions");
    this.tradingDay = Objects.requireNonNull(tradingDay, "tradingDay");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * Prepares the native QuickFIX/J JDBC tables for {@code tradingDay} before the acceptor starts.
   *
   * @return the resolved trading-day session epoch and transition kind
   * @throws IllegalStateException if unresolved prior-day intents or active quarantines remain, or
   *     the configured day regresses behind an already initialized trading day
   */
  public SessionEpoch prepareForTradingDay() {
    final SessionEpoch epoch =
        Objects.requireNonNull(transactions.execute(status -> transitionWithinTransaction()));
    activeInitializedAt.set(epoch.initializedAt());
    return epoch;
  }

  /** Persists that explicit close-day was requested for the active trading day (#381). */
  public void recordCloseRequested(Instant requestedAt) {
    Objects.requireNonNull(requestedAt, "requestedAt");
    final long now = requestedAt.toEpochMilli();
    transactions.executeWithoutResult(
        status -> {
          final int updated =
              jdbcClient
                  .sql(
                      """
                      UPDATE quickfix_gateway.fix_protocol_session_day
                      SET close_requested_at_unix_ms = COALESCE(close_requested_at_unix_ms, :now)
                      WHERE singleton AND trading_day = :tradingDay
                      """)
                  .param("now", now)
                  .param("tradingDay", tradingDay)
                  .update();
          if (updated == 0) {
            jdbcClient
                .sql(
                    """
                    INSERT INTO quickfix_gateway.fix_protocol_session_day
                      (singleton, trading_day, initialized_at_unix_ms, close_requested_at_unix_ms)
                    VALUES (TRUE, :tradingDay, :now, :now)
                    ON CONFLICT (singleton) DO UPDATE
                    SET close_requested_at_unix_ms =
                        COALESCE(quickfix_gateway.fix_protocol_session_day.close_requested_at_unix_ms, :now)
                    WHERE quickfix_gateway.fix_protocol_session_day.trading_day = :tradingDay
                    """)
                .param("tradingDay", tradingDay)
                .param("now", now)
                .update();
          }
        });
  }

  /** Returns whether explicit close-day was already requested for {@code tradingDay}. */
  public boolean isCloseRequested() {
    return Boolean.TRUE.equals(
        jdbcClient
            .sql(
                """
                SELECT EXISTS (
                  SELECT 1 FROM quickfix_gateway.fix_protocol_session_day
                  WHERE singleton AND trading_day = :tradingDay
                    AND close_requested_at_unix_ms IS NOT NULL
                )
                """)
            .param("tradingDay", tradingDay)
            .query(Boolean.class)
            .single());
  }

  /** Returns the initialized timestamp of the active daily FIX protocol session, if prepared. */
  public Optional<Instant> sessionInitializedAt() {
    return Optional.ofNullable(activeInitializedAt.get());
  }

  /**
   * Rejects FIX resends that originated before the current trading day's protocol session began.
   *
   * <p>Fails closed if invoked before {@link #prepareForTradingDay()} has initialized the session
   * epoch.
   */
  public boolean isStalePriorSessionResend(Message message) {
    final Instant initializedAt = activeInitializedAt.get();
    if (initializedAt == null) {
      throw new IllegalStateException("Daily FIX session boundary has not been prepared");
    }
    return isBeforeSessionEpoch(message, initializedAt);
  }

  static boolean isBeforeSessionEpoch(Message message, Instant initializedAt) {
    try {
      final Message.Header header = message.getHeader();
      if (header.isSetField(PossDupFlag.FIELD) && header.getBoolean(PossDupFlag.FIELD)) {
        if (!header.isSetField(OrigSendingTime.FIELD)) {
          return true;
        }
        final Instant origSendingTime =
            header.getUtcTimeStamp(OrigSendingTime.FIELD).toInstant(ZoneOffset.UTC);
        if (origSendingTime.isBefore(initializedAt)) {
          return true;
        }
      }
      if (header.isSetField(PossResend.FIELD) && header.getBoolean(PossResend.FIELD)) {
        if (!message.isSetField(TransactTime.FIELD)) {
          return true;
        }
        final Instant transactTime =
            message.getUtcTimeStamp(TransactTime.FIELD).toInstant(ZoneOffset.UTC);
        if (transactTime.isBefore(initializedAt)) {
          return true;
        }
      }
      return false;
    } catch (FieldNotFound failure) {
      return true;
    }
  }

  private SessionEpoch transitionWithinTransaction() {
    requireSafeHistory();
    final Optional<StoredDay> stored =
        jdbcClient
            .sql(
                """
                SELECT trading_day, initialized_at_unix_ms, close_requested_at_unix_ms
                FROM quickfix_gateway.fix_protocol_session_day
                WHERE singleton
                FOR UPDATE
                """)
            .query(
                (rows, index) -> {
                  final Long closeMs = rows.getObject("close_requested_at_unix_ms", Long.class);
                  return new StoredDay(
                      rows.getObject("trading_day", LocalDate.class),
                      Instant.ofEpochMilli(rows.getLong("initialized_at_unix_ms")),
                      closeMs != null);
                })
            .optional();

    if (stored.isEmpty()) {
      return initializeAbsentDay();
    }
    final StoredDay current = stored.orElseThrow();
    if (current.tradingDay().equals(tradingDay)) {
      return new SessionEpoch(
          tradingDay, current.initializedAt(), Transition.PRESERVED, current.closeRequested());
    }
    if (current.tradingDay().isAfter(tradingDay)) {
      throw new IllegalStateException(
          "Refusing stale FIX trading day "
              + tradingDay
              + " after initialized session day "
              + current.tradingDay());
    }

    requireNoActiveQuarantines();
    clearQuickFixProtocolStore();
    final Instant now = Instant.ofEpochMilli(clock.millis());
    jdbcClient
        .sql(
            """
            UPDATE quickfix_gateway.fix_protocol_session_day
            SET trading_day = :tradingDay,
                initialized_at_unix_ms = :initializedAt,
                close_requested_at_unix_ms = NULL
            WHERE singleton
            """)
        .param("tradingDay", tradingDay)
        .param("initializedAt", now.toEpochMilli())
        .update();
    return new SessionEpoch(tradingDay, now, Transition.ROTATED, false);
  }

  private SessionEpoch initializeAbsentDay() {
    final boolean hasCurrentDayIntents =
        Boolean.TRUE.equals(
            jdbcClient
                .sql(
                    """
                    SELECT EXISTS (
                      SELECT 1 FROM quickfix_gateway.fix_command_intents
                      WHERE trading_day = :tradingDay
                    )
                    """)
                .param("tradingDay", tradingDay)
                .query(Boolean.class)
                .single());
    final boolean hasExistingSessions =
        Boolean.TRUE.equals(
            jdbcClient
                .sql("SELECT EXISTS (SELECT 1 FROM quickfix_gateway.sessions)")
                .query(Boolean.class)
                .single());
    final Transition transition;
    if (!hasCurrentDayIntents && hasExistingSessions) {
      requireNoActiveQuarantines();
      clearQuickFixProtocolStore();
      transition = Transition.ROTATED;
    } else {
      transition = Transition.INITIALIZED;
    }
    final Instant now = Instant.ofEpochMilli(clock.millis());
    jdbcClient
        .sql(
            """
            INSERT INTO quickfix_gateway.fix_protocol_session_day
              (singleton, trading_day, initialized_at_unix_ms, close_requested_at_unix_ms)
            VALUES (TRUE, :tradingDay, :initializedAt, NULL)
            """)
        .param("tradingDay", tradingDay)
        .param("initializedAt", now.toEpochMilli())
        .update();
    return new SessionEpoch(tradingDay, now, transition, false);
  }

  private void requireSafeHistory() {
    final boolean unresolvedPriorDay =
        Boolean.TRUE.equals(
            jdbcClient
                .sql(
                    """
                    SELECT EXISTS (
                      SELECT 1 FROM quickfix_gateway.fix_command_intents
                      WHERE trading_day <> :tradingDay AND state IN ('UNKNOWN', 'PENDING')
                    )
                    """)
                .param("tradingDay", tradingDay)
                .query(Boolean.class)
                .single());
    if (unresolvedPriorDay) {
      throw new IllegalStateException("Prior trading day has unresolved durable FIX intents");
    }
    final boolean futureDayExists =
        Boolean.TRUE.equals(
            jdbcClient
                .sql(
                    """
                    SELECT EXISTS (
                      SELECT 1 FROM quickfix_gateway.fix_command_intents
                      WHERE trading_day > :tradingDay
                    )
                    """)
                .param("tradingDay", tradingDay)
                .query(Boolean.class)
                .single());
    if (futureDayExists) {
      throw new IllegalStateException(
          "Refusing stale FIX trading day earlier than persisted durable FIX intents");
    }
  }

  private void requireNoActiveQuarantines() {
    final boolean activeQuarantine =
        Boolean.TRUE.equals(
            jdbcClient
                .sql(
                    """
                    SELECT EXISTS (
                      SELECT 1 FROM quickfix_gateway.matching_consumer_quarantines
                      WHERE status = 'QUARANTINED'
                    )
                    """)
                .query(Boolean.class)
                .single());
    if (activeQuarantine) {
      throw new IllegalStateException(
          "Active Gateway consumer quarantine prevents FIX protocol session rotation");
    }
  }

  private void clearQuickFixProtocolStore() {
    jdbcClient.sql("DELETE FROM quickfix_gateway.messages").update();
    jdbcClient.sql("DELETE FROM quickfix_gateway.sessions").update();
  }

  private record StoredDay(
      LocalDate tradingDay, Instant initializedAt, boolean closeRequested) {}

  /** Outcome of aligning the QuickFIX/J JDBC store with the configured trading day. */
  public enum Transition {
    INITIALIZED,
    PRESERVED,
    ROTATED
  }

  /** Immutable snapshot of the active trading-day protocol session epoch. */
  public record SessionEpoch(
      LocalDate tradingDay,
      Instant initializedAt,
      Transition transition,
      boolean closeRequested) {}
}
