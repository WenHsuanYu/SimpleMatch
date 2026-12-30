package com.simplematch.quickfixgateway.wal;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.SessionID;

/** Owns the Gateway's short PostgreSQL command-claim and outcome transactions. */
public final class DurableIntentStore implements AutoCloseable {
  /** Default local PostgreSQL transaction timeout when not overridden by configuration. */
  public static final Duration DEFAULT_TRANSACTION_TIMEOUT = Duration.ofSeconds(3);
  private static final Duration MAX_TRANSACTION_TIMEOUT = Duration.ofMinutes(1);
  private static final String FIND_KEY =
      """
      SELECT * FROM quickfix_gateway.fix_command_intents
      WHERE sender_comp_id = :senderCompId AND target_comp_id = :targetCompId
        AND trading_day = :tradingDay AND cl_ord_id = :clOrdId
      """;
  private final Object writeLock = new Object();
  private final JdbcTemplate jdbc;
  private final JdbcClient jdbcClient;
  private final TransactionTemplate writeTransactions;
  private final TransactionTemplate readTransactions;
  private final String transactionTimeoutSql;
  private final LocalDate tradingDay;
  private final VenueMic venue;
  private final AtomicBoolean failed = new AtomicBoolean();

  /** Uses the existing Gateway JDBC resource and default local transaction timeout. */
  public DurableIntentStore(
      JdbcTemplate jdbc, TransactionTemplate transactions, LocalDate tradingDay, VenueMic venue) {
    this(builder(jdbc, transactions, tradingDay, venue));
  }

  private DurableIntentStore(Builder builder) {
    this.jdbc = builder.jdbc;
    this.jdbcClient = JdbcClient.create(this.jdbc);
    this.writeTransactions = builder.transactions;
    this.readTransactions = readOnlyTemplate(builder.transactions);
    final Duration timeout = builder.transactionTimeout;
    if (timeout.isZero() || timeout.isNegative() || timeout.compareTo(MAX_TRANSACTION_TIMEOUT) > 0) {
      throw new IllegalArgumentException(
          "WAL transactionTimeout must be positive and at most 1 minute");
    }
    this.transactionTimeoutSql = "SET LOCAL transaction_timeout = '" + timeout.toMillis() + "ms'";
    this.tradingDay = builder.tradingDay;
    this.venue = builder.venue;
  }

  /** Starts a builder with the required JDBC, transaction, trading-day, and venue scope. */
  public static Builder builder(
      JdbcTemplate jdbc, TransactionTemplate transactions, LocalDate tradingDay, VenueMic venue) {
    return new Builder(jdbc, transactions, tradingDay, venue);
  }

  /** Configures optional PostgreSQL transaction tuning for {@link DurableIntentStore}. */
  public static final class Builder {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final LocalDate tradingDay;
    private final VenueMic venue;
    private Duration transactionTimeout = DEFAULT_TRANSACTION_TIMEOUT;

    private Builder(
        JdbcTemplate jdbc,
        TransactionTemplate transactions,
        LocalDate tradingDay,
        VenueMic venue) {
      this.jdbc = Objects.requireNonNull(jdbc);
      this.transactions = Objects.requireNonNull(transactions);
      this.tradingDay = Objects.requireNonNull(tradingDay);
      this.venue = Objects.requireNonNull(venue);
    }

    /** Overrides the local PostgreSQL transaction timeout (positive, at most 1 minute). */
    public Builder transactionTimeout(Duration transactionTimeout) {
      this.transactionTimeout =
          Objects.requireNonNull(transactionTimeout, "transactionTimeout");
      return this;
    }

    /** Creates the validated durable intent store. */
    public DurableIntentStore build() {
      return new DurableIntentStore(this);
    }
  }

  private static TransactionTemplate readOnlyTemplate(TransactionTemplate source) {
    final PlatformTransactionManager manager = source.getTransactionManager();
    if (manager == null) {
      return source;
    }
    final TransactionTemplate readOnly = new TransactionTemplate(manager);
    readOnly.setReadOnly(true);
    readOnly.setPropagationBehavior(source.getPropagationBehavior());
    readOnly.setIsolationLevel(source.getIsolationLevel());
    return readOnly;
  }

  /**
   * Resolves a business key before allocating a command ID. A first insertion atomically commits
   * the original facts and possible-submission claim before the caller may invoke Risk.
   */
  public Claim claim(FixCommandIntent intent, Instant receivedAt) {
    synchronized (writeLock) {
      return transaction(writeTransactions, "Could not claim durable FIX intent", () -> {
        final Optional<Claim> previous = resolveExisting(intent);
        if (previous.isPresent()) {
          return previous.orElseThrow();
        }
        final WalRecord record = intent.identify(SimpleMatchUuids.uuidV7().toString(), receivedAt);
        final Entry entry = new Entry(record, canonicalIdentity(record),
            WalRecoveryState.UNKNOWN, "", "");
        return insert(entry) == 1 ? new Claim(ClaimType.FIRST, entry)
            : resolveExisting(intent).orElseThrow();
      });
    }
  }

  /** Rechecks the permission epoch inside the same claim/snapshot serialization boundary. */
  public Optional<Claim> claimWhenPermitted(
      FixCommandIntent intent, Instant receivedAt, BooleanSupplier permitted) {
    synchronized (writeLock) {
      return permitted.getAsBoolean()
          ? Optional.of(claim(intent, receivedAt))
          : findExisting(intent);
    }
  }

  /** Resolves an already committed intent without granting first-submission permission. */
  public Optional<Claim> findExisting(FixCommandIntent intent) {
    return transaction(
        readTransactions, "Could not resolve durable FIX intent", () -> resolveExisting(intent));
  }

  private Optional<Claim> resolveExisting(FixCommandIntent intent) {
    return findKey(intent.session(), intent.orderReference().clOrdId(), false)
        .map(entry -> new Claim(
            intent.matches(entry.record()) ? ClaimType.REPEAT : ClaimType.CONFLICT, entry));
  }

  private String canonicalIdentity(WalRecord record) {
    if (record.command() instanceof WalCommand.Cancel) {
      final Entry original = findKey(record.session(), record.origClOrdId(), true)
          .filter(entry -> ownsOriginal(entry, record.session()))
          .orElseThrow(
              () -> new NonLatchingIntentException(
                  "Cancellation has no owned original intent"));
      final WalRecord order = original.record();
      if (!original.eligibleForCancel()
          || !order.orderId().equals(record.orderId())
          || !order.accountId().equals(record.accountId())
          || !order.brokerCode().equals(record.brokerCode())
          || !order.symbol().equals(record.symbol()) || !order.side().equals(record.side())) {
        throw new NonLatchingIntentException(
            "Cancellation conflicts with durable original order");
      }
      return original.canonicalOrderId();
    }
    return record.recordId();
  }

  /** Finds the original new command by the complete authenticated FIX session and current day. */
  public Optional<Entry> findOriginal(SessionID session, String clOrdId) {
    final FixSessionIdentity identity =
        new FixSessionIdentity(
            /* senderCompId= */ session.getTargetCompID(),
            /* targetCompId= */ session.getSenderCompID(),
            session.toString());
    return transaction(readTransactions, "Could not resolve durable original FIX intent",
        () -> findKey(identity, clOrdId, false).filter(entry -> ownsOriginal(entry, identity)));
  }

  private static boolean ownsOriginal(Entry entry, FixSessionIdentity session) {
    return entry.record().command() instanceof WalCommand.NewOrder
        && entry.record().session().equals(session);
  }

  private Optional<Entry> findKey(FixSessionIdentity session, String clOrdId, boolean lock) {
    return jdbcClient.sql(lock ? FIND_KEY + " FOR UPDATE" : FIND_KEY)
        .param("senderCompId", session.senderCompId())
        .param("targetCompId", session.targetCompId())
        .param("tradingDay", tradingDay)
        .param("clOrdId", clOrdId)
        .query((rows, index) -> read(rows))
        .optional();
  }

  private int insert(Entry entry) {
    final WalRecord record = entry.record();
    return jdbcClient.sql(
        """
        INSERT INTO quickfix_gateway.fix_command_intents (
          command_id, trading_day, sender_comp_id, target_comp_id, session_id,
          cl_ord_id, orig_cl_ord_id, fix_order_id, canonical_order_id, venue_mic, account_id,
          symbol, side, quantity, price, order_type, tif, created_at, broker_code,
          state, reason_code, reason_text)
        VALUES (
          :commandId, :tradingDay, :senderCompId, :targetCompId, :sessionId,
          :clOrdId, :origClOrdId, :fixOrderId, :canonicalOrderId, :venueMic, :accountId,
          :symbol, :side, :quantity, :price, :orderType, :tif, :createdAt, :brokerCode,
          'UNKNOWN', '', '')
        ON CONFLICT (sender_comp_id, target_comp_id, trading_day, cl_ord_id) DO NOTHING
        """)
        .param("commandId", UUID.fromString(record.recordId()))
        .param("tradingDay", tradingDay)
        .param("senderCompId", record.senderCompId())
        .param("targetCompId", record.targetCompId())
        .param("sessionId", record.session().authenticatedSessionId())
        .param("clOrdId", record.clOrdId())
        .param("origClOrdId", record.origClOrdId())
        .param("fixOrderId", record.orderId())
        .param("canonicalOrderId", UUID.fromString(entry.canonicalOrderId()))
        .param("venueMic", venue.name())
        .param("accountId", UUID.fromString(record.accountId()))
        .param("symbol", record.symbol())
        .param("side", encodeSide(record.side()))
        .param("quantity", record.quantity())
        .param("price", record.price())
        .param("orderType", encodeOrderType(record.orderType()))
        .param("tif", encodeTimeInForce(record.tif()))
        .param("createdAt", record.createdAtUnixMs())
        .param("brokerCode", record.brokerCode())
        .update();
  }

  /** Records only monotonic knowledge of the Risk outcome, atomically with its report reason. */
  public void recordOutcome(
      String commandId, WalRecoveryState state, String reasonCode, String reasonText) {
    final String code = Objects.requireNonNullElse(reasonCode, "");
    final String text = Objects.requireNonNullElse(reasonText, "");
    synchronized (writeLock) {
      transaction(writeTransactions, "Could not persist durable FIX outcome", () -> {
        final int updated = jdbcClient.sql(
            """
            UPDATE quickfix_gateway.fix_command_intents
            SET state = :state, reason_code = :reasonCode, reason_text = :reasonText
            WHERE command_id = :commandId AND trading_day = :tradingDay
              AND (state = 'UNKNOWN' OR (state = 'PENDING' AND :state <> 'UNKNOWN')
                OR (state = :state AND reason_code = :reasonCode AND reason_text = :reasonText))
            """)
            .param("state", state.name())
            .param("reasonCode", code)
            .param("reasonText", text)
            .param("commandId", UUID.fromString(commandId))
            .param("tradingDay", tradingDay)
            .update();
        if (updated != 1) {
          throw new NonLatchingIntentException("Invalid durable FIX outcome transition");
        }
        return updated;
      });
    }
  }

  /** Returns a snapshot for startup recovery; a prior unresolved day cannot be remapped. */
  public List<Entry> recoveryEntries() {
    return transaction(readTransactions, "Could not read durable FIX intents", () -> {
      final boolean previous = Boolean.TRUE.equals(jdbcClient.sql(
          """
          SELECT EXISTS (SELECT 1 FROM quickfix_gateway.fix_command_intents
                         WHERE trading_day <> :tradingDay AND state IN ('UNKNOWN', 'PENDING'))
          """)
          .param("tradingDay", tradingDay)
          .query(Boolean.class)
          .single());
      if (previous) {
        throw new NonLatchingIntentException(
            "Prior trading day has unresolved durable FIX intents");
      }
      return List.copyOf(jdbcClient.sql(
          """
          SELECT * FROM quickfix_gateway.fix_command_intents
          WHERE trading_day = :tradingDay ORDER BY intent_sequence
          """)
          .param("tradingDay", tradingDay)
          .query((rows, index) -> read(rows))
          .list());
    });
  }

  private Entry read(ResultSet rows) throws SQLException {
    if (!venue.name().equals(rows.getString("venue_mic"))) {
      throw new IllegalStateException("Durable FIX venue disagrees with configured ingress");
    }
    final String original = rows.getString("orig_cl_ord_id");
    final String symbol = rows.getString("symbol");
    final Optional<OrderSide> side = decodeSide(rows.getString("side"));
    final WalCommand command = original.isEmpty()
        ? new WalCommand.NewOrder(new WalOrderTerms(
            symbol,
            side.orElseThrow(() -> new IllegalStateException("Durable new-order side is missing")),
            rows.getString("quantity"),
            rows.getString("price"),
            decodeOrderType(rows.getString("order_type")),
            decodeTimeInForce(rows.getString("tif"))))
        : new WalCommand.Cancel(symbol, side);
    final WalRecord record = new WalRecord(
        new WalMetadata(rows.getString("command_id"),
            rows.getLong("created_at"), "quickfix-gateway"),
        new FixSessionIdentity(rows.getString("sender_comp_id"), rows.getString("target_comp_id"),
            rows.getString("session_id")),
        new WalOrderReference(rows.getString("fix_order_id"), rows.getString("cl_ord_id"),
            original, rows.getString("account_id"), rows.getString("broker_code")),
        command);
    final String canonical = rows.getString("canonical_order_id");
    if (command instanceof WalCommand.NewOrder && !canonical.equals(record.recordId())) {
      throw new IllegalStateException("Durable FIX new-order canonical identity disagrees");
    }
    return new Entry(record, canonical, WalRecoveryState.valueOf(rows.getString("state")),
        rows.getString("reason_code"), rows.getString("reason_text"));
  }

  private static String encodeSide(Optional<OrderSide> side) {
    return side.map(value -> switch (value) {
      case BUY -> "SIDE_BUY";
      case SELL -> "SIDE_SELL";
    }).orElse("SIDE_UNSPECIFIED");
  }

  private static Optional<OrderSide> decodeSide(String raw) {
    return switch (raw) {
      case "SIDE_BUY" -> Optional.of(OrderSide.BUY);
      case "SIDE_SELL" -> Optional.of(OrderSide.SELL);
      case "SIDE_UNSPECIFIED" -> Optional.empty();
      default -> throw new IllegalStateException("Stored durable FIX side is invalid: " + raw);
    };
  }

  private static String encodeOrderType(Optional<OrderType> orderType) {
    return orderType.map(value -> switch (value) {
      case LIMIT -> "ORDER_TYPE_LIMIT";
      case MARKET -> "ORDER_TYPE_MARKET";
    }).orElse("ORDER_TYPE_UNSPECIFIED");
  }

  private static OrderType decodeOrderType(String raw) {
    return switch (raw) {
      case "ORDER_TYPE_LIMIT" -> OrderType.LIMIT;
      case "ORDER_TYPE_MARKET" -> OrderType.MARKET;
      default -> throw new IllegalStateException(
          "Stored durable FIX order_type is invalid: " + raw);
    };
  }

  private static String encodeTimeInForce(Optional<TimeInForce> tif) {
    return tif.map(value -> switch (value) {
      case ROD -> "TIME_IN_FORCE_ROD";
      case IOC -> "TIME_IN_FORCE_IOC";
      case FOK -> "TIME_IN_FORCE_FOK";
    }).orElse("TIME_IN_FORCE_UNSPECIFIED");
  }

  private static TimeInForce decodeTimeInForce(String raw) {
    return switch (raw) {
      case "TIME_IN_FORCE_ROD" -> TimeInForce.ROD;
      case "TIME_IN_FORCE_IOC" -> TimeInForce.IOC;
      case "TIME_IN_FORCE_FOK" -> TimeInForce.FOK;
      default -> throw new IllegalStateException("Stored durable FIX tif is invalid: " + raw);
    };
  }

  /** A persistence-corruption fault fences this owner until manual reconciliation and restart. */
  public boolean isAvailable() {
    return !failed.get();
  }

  private <T> T transaction(
      TransactionTemplate template, String failureMessage, Supplier<T> action) {
    if (failed.get()) {
      throw new IllegalStateException("Durable FIX intent store is unavailable");
    }
    if (TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new NonLatchingIntentException("Durable FIX intent requires an independent commit");
    }
    try {
      return Objects.requireNonNull(template.execute(status -> {
        jdbc.execute(transactionTimeoutSql);
        return action.get();
      }));
    } catch (NonLatchingIntentException | QueryTimeoutException failure) {
      throw failure;
    } catch (IllegalStateException failure) {
      failed.set(true);
      throw failure;
    } catch (RuntimeException failure) {
      failed.set(true);
      throw new IllegalStateException(failureMessage, failure);
    }
  }

  @Override
  public void close() {
    synchronized (writeLock) {
      failed.set(true);
    }
  }

  /** Business/conflict or caller-usage failure that must not permanently fence the Gateway. */
  private static final class NonLatchingIntentException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    NonLatchingIntentException(String message) {
      super(message);
    }
  }

  /** Original durable command, canonical Risk order identity, and latest outcome knowledge. */
  public record Entry(
      WalRecord record, String canonicalOrderId, WalRecoveryState state,
      String reasonCode, String reasonText) {
    /** Returns whether this original order has authoritative admission context. */
    public boolean eligibleForCancel() {
      return state == WalRecoveryState.ACCEPTED || state == WalRecoveryState.PENDING;
    }
  }

  /** The local transaction's decision, before any remote effect. */
  public record Claim(ClaimType type, Entry entry) {}

  /** Distinguishes first submission permission from equivalent resend and conflicting key reuse. */
  public enum ClaimType {
    FIRST,
    REPEAT,
    CONFLICT
  }
}
