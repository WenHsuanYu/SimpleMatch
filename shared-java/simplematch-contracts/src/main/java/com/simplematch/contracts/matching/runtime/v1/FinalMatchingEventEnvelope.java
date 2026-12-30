package com.simplematch.contracts.matching.runtime.v1;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.proto.v1.matching.MatchingEvent;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Validated final Matching Event together with the SHA-256 of its exact Kafka value bytes.
 *
 * <p>Critical consumers must construct this envelope before parsing-derived business behavior. The
 * raw hash is deliberately calculated from the received bytes, never from a reserialized Protobuf
 * message.
 */
public final class FinalMatchingEventEnvelope {
  private final MatchingEvent event;
  private final byte[] rawValue;
  private final byte[] payloadSha256;

  private FinalMatchingEventEnvelope(byte[] rawValue) throws InvalidProtocolBufferException {
    this.rawValue = Objects.requireNonNull(rawValue, "rawValue").clone();
    this.payloadSha256 = sha256(this.rawValue);
    this.event = MatchingEvent.parseFrom(this.rawValue);
    FinalMatchingEventValidator.validate(this.event);
  }

  /** Parses the final event and fingerprints precisely the value bytes received from Kafka. */
  public static FinalMatchingEventEnvelope parse(byte[] rawValue)
      throws InvalidProtocolBufferException {
    return new FinalMatchingEventEnvelope(rawValue);
  }

  /** Returns the stable 20-byte binary event key for durable storage and transport checks. */
  public byte[] eventIdBytes() {
    return event.getEventId().toByteArray();
  }

  /** Renders the binary event identity for logs and text-only local persistence fields. */
  public String eventIdHex() {
    return HexFormat.of().formatHex(eventIdBytes());
  }

  /** Returns the validated final Matching Event. */
  public MatchingEvent event() {
    return event;
  }

  /** Returns the received Kafka value bytes without exposing the internal representation. */
  public byte[] rawValue() {
    return rawValue.clone();
  }

  /** Returns the exact-record SHA-256 without exposing the internal representation. */
  public byte[] payloadSha256() {
    return payloadSha256.clone();
  }

  /** Renders a raw value hash for APIs and quarantine diagnostics. */
  public String payloadSha256Hex() {
    return HexFormat.of().formatHex(payloadSha256);
  }

  /** Computes SHA-256 without treating a parsed Protobuf representation as canonical bytes. */
  public static byte[] sha256(byte[] value) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(value);
    } catch (NoSuchAlgorithmException unavailable) {
      throw new IllegalStateException("SHA-256 must be available in the Java runtime", unavailable);
    }
  }
}
