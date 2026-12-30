package com.simplematch.tradingquery.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import java.math.BigDecimal;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Objects;
import java.util.UUID;

/**
 * Unforgeable, validated Account lifecycle wire event paired with the SHA-256 of its exact Kafka
 * value bytes.
 *
 * <p>Enforces wire identity, capacity-only exclusivity, date, revision, and decimal bounds once at
 * {@link #parse(byte[])} so malformed payloads fail fast before opening a PostgreSQL transaction.
 */
public final class ValidatedAccountLifecycleEvent {
  private final AccountLifecycleEvent event;
  private final UUID eventId;
  private final UUID accountId;
  private final String rawAccountId;
  private final Capacity capacity;
  private final byte[] payloadSha256;

  private ValidatedAccountLifecycleEvent(byte[] rawPayload) throws InvalidProtocolBufferException {
    Objects.requireNonNull(rawPayload, "rawPayload");
    this.event = AccountLifecycleEvent.parseFrom(rawPayload);
    final boolean isCapacity = event.hasCapacity();
    this.eventId = parseCanonicalEventId(event.getMetadata().getEventId(), isCapacity);
    this.rawAccountId = event.getAccountId();
    this.accountId = parseAccountId(rawAccountId, isCapacity);
    this.capacity = isCapacity ? parseCapacity(event, accountId, rawAccountId) : null;
    this.payloadSha256 = sha256(rawPayload);
  }

  /** Parses, validates, and fingerprints exact Kafka value bytes into an unforgeable event. */
  public static ValidatedAccountLifecycleEvent parse(byte[] rawPayload)
      throws InvalidProtocolBufferException {
    return new ValidatedAccountLifecycleEvent(rawPayload);
  }

  /** Reports whether a parse or validation failure originated from a capacity event. */
  public static boolean isCapacityParseFailure(Throwable failure) {
    return failure instanceof InvalidCapacityEventException
        || (failure instanceof InvalidProtocolBufferException invalid
            && invalid.getUnfinishedMessage() instanceof AccountLifecycleEvent partial
            && partial.hasCapacity());
  }

  /** Reports whether this validated event carries a daily buy-capacity snapshot. */
  public boolean isCapacity() {
    return capacity != null;
  }

  /** Checks whether a transport key matches the validated event's wire Account ID. */
  public boolean matchesAccountId(String candidate) {
    return rawAccountId.equals(candidate);
  }

  AccountLifecycleEvent event() {
    return event;
  }

  Capacity capacity() {
    return capacity;
  }

  UUID eventId() {
    return eventId;
  }

  UUID accountId() {
    return accountId;
  }

  byte[] payloadSha256() {
    return payloadSha256.clone();
  }

  /** Pre-parsed, validated daily buy-capacity snapshot fields bound directly by JDBC. */
  record Capacity(
      LocalDate tradingDay,
      long revision,
      NotionalLimits notionals,
      long createdAtUnixMs) {}

  /** Exact TWD notional breakdown for one Account daily buy-capacity snapshot. */
  record NotionalLimits(
      BigDecimal approved,
      BigDecimal reserved,
      BigDecimal utilized,
      BigDecimal available) {}

  /** Signals a wire validation failure on an event whose capacity payload was present. */
  private static final class InvalidCapacityEventException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    private InvalidCapacityEventException(String message) {
      super(message);
    }

    private InvalidCapacityEventException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  private static UUID parseCanonicalEventId(String rawEventId, boolean isCapacity) {
    final UUID parsed;
    try {
      parsed = UUID.fromString(rawEventId);
    } catch (IllegalArgumentException invalid) {
      throw invalidEvent(
          "Account lifecycle event_id must be a canonical lowercase UUID", invalid, isCapacity);
    }
    if (!parsed.toString().equals(rawEventId)) {
      throw invalidEvent(
          "Account lifecycle event_id must be a canonical lowercase UUID", null, isCapacity);
    }
    return parsed;
  }

  private static UUID parseAccountId(String rawAccountId, boolean isCapacity) {
    try {
      return UUID.fromString(rawAccountId);
    } catch (IllegalArgumentException invalid) {
      throw invalidEvent("Account lifecycle account_id must be a UUID", invalid, isCapacity);
    }
  }

  private static Capacity parseCapacity(
      AccountLifecycleEvent event, UUID accountId, String rawAccountId) {
    if (!event.getOrderId().isEmpty()
        || event.getStateValue() != 0
        || event.getReservedNotionalUnits() != 0L
        || event.getReservedQuantityShares() != 0L
        || !event.getReasonCode().isEmpty()
        || !event.getReasonDetail().isEmpty()
        || !"account-service".equals(event.getMetadata().getSourceService())
        || event.getMetadata().getCreatedAtUnixMs() < 0) {
      throw new InvalidCapacityEventException("Invalid Account capacity-only event");
    }
    final var snapshot = event.getCapacity();
    final String date = snapshot.getTradingDay();
    final LocalDate day;
    try {
      day = LocalDate.parse(date);
    } catch (DateTimeParseException invalid) {
      throw new InvalidCapacityEventException("Invalid Account capacity trading day", invalid);
    }
    if (!accountId.toString().equals(rawAccountId)
        || date.length() != 10
        || !day.toString().equals(date)
        || day.getYear() < 1
        || !snapshot.hasRevision()
        || snapshot.getRevision() < 0) {
      throw new InvalidCapacityEventException("Invalid Account capacity identity or revision");
    }
    return new Capacity(
        day,
        snapshot.getRevision(),
        new NotionalLimits(
            parseAmount(snapshot.getApprovedNotional()),
            parseAmount(snapshot.getReservedNotional()),
            parseAmount(snapshot.getUtilizedNotional()),
            parseAmount(snapshot.getAvailableNotional())),
        event.getMetadata().getCreatedAtUnixMs());
  }

  private static BigDecimal parseAmount(String value) {
    if (value.length() > 39) {
      throw new InvalidCapacityEventException("Account capacity amount exceeds aggregate range");
    }
    final BigDecimal parsed;
    try {
      parsed = new BigDecimal(value);
    } catch (NumberFormatException invalid) {
      throw new InvalidCapacityEventException("Invalid Account capacity decimal amount", invalid);
    }
    if (parsed.scale() != 4
        || parsed.precision() > 38
        || parsed.signum() < 0
        || !value.equals(parsed.toPlainString())) {
      throw new InvalidCapacityEventException("Invalid Account capacity decimal amount");
    }
    return parsed;
  }

  private static IllegalArgumentException invalidEvent(
      String message, Throwable cause, boolean isCapacity) {
    if (isCapacity) {
      return cause == null
          ? new InvalidCapacityEventException(message)
          : new InvalidCapacityEventException(message, cause);
    }
    return cause == null
        ? new IllegalArgumentException(message)
        : new IllegalArgumentException(message, cause);
  }

  private static byte[] sha256(byte[] value) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(value);
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException(
          "SHA-256 must be available in the Java runtime", unavailable);
    }
  }
}
