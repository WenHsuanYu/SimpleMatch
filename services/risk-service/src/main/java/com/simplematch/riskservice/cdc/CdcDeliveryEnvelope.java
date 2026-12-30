package com.simplematch.riskservice.cdc;

import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;

/** Immutable Debezium envelope compared with one authoritative Risk outbox row. */
public final class CdcDeliveryEnvelope {
  private final UUID eventId;
  private final String messageKey;
  private final Payload payload;
  private final long publishedAtUnixMs;

  /** Creates an immutable CDC envelope with validated identity, payload, and timestamp. */
  public CdcDeliveryEnvelope(
      UUID eventId, String messageKey, Payload payload, long publishedAtUnixMs) {
    this.eventId = Objects.requireNonNull(eventId, "eventId");
    this.messageKey = CdcDeliveryEnvelopeValidator.requireText(messageKey, "messageKey");
    this.payload = Objects.requireNonNull(payload, "payload");
    this.publishedAtUnixMs =
        CdcDeliveryEnvelopeValidator.requireNonNegative(publishedAtUnixMs, "publishedAtUnixMs");
  }

  /** Immutable Debezium payload bytes, event type, and serialized headers. */
  public static final class Payload {
    private final byte[] bytes;
    private final String type;
    private final String headersJson;

    /** Defensively copies payload bytes and validates required payload metadata. */
    public Payload(byte[] bytes, String type, String headersJson) {
      this.bytes = CdcDeliveryEnvelopeValidator.copyPayload(bytes);
      this.type = CdcDeliveryEnvelopeValidator.requireText(type, "payloadType");
      this.headersJson = CdcDeliveryEnvelopeValidator.requireText(headersJson, "headersJson");
    }

    /** Returns a defensive copy of the payload bytes. */
    public byte[] bytes() {
      return bytes.clone();
    }

    /** Returns the Debezium event type header. */
    public String type() {
      return type;
    }

    /** Returns the serialized outbox headers. */
    public String headersJson() {
      return headersJson;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof Payload that)) {
        return false;
      }
      return Arrays.equals(bytes, that.bytes)
          && Objects.equals(type, that.type)
          && Objects.equals(headersJson, that.headersJson);
    }

    @Override
    public int hashCode() {
      return 31 * Objects.hash(type, headersJson) + Arrays.hashCode(bytes);
    }
  }

  /** Returns the exact Risk outbox event identity. */
  public UUID eventId() {
    return eventId;
  }

  /** Returns the exact Kafka message key. */
  public String messageKey() {
    return messageKey;
  }

  /** Returns a defensive copy of the exact Kafka payload bytes. */
  public byte[] payload() {
    return payload.bytes();
  }

  /** Returns the exact Debezium event type header. */
  public String payloadType() {
    return payload.type();
  }

  /** Returns the exact serialized outbox headers. */
  public String headersJson() {
    return payload.headersJson();
  }

  /** Returns the publication timestamp carried by Kafka. */
  public long publishedAtUnixMs() {
    return publishedAtUnixMs;
  }

  /** Compares payload bytes rather than array identity. */
  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof CdcDeliveryEnvelope envelope)) {
      return false;
    }
    return publishedAtUnixMs == envelope.publishedAtUnixMs
        && Objects.equals(eventId, envelope.eventId)
        && Objects.equals(messageKey, envelope.messageKey)
        && Objects.equals(payload, envelope.payload);
  }

  /** Hashes payload bytes consistently with {@link #equals(Object)}. */
  @Override
  public int hashCode() {
    return Objects.hash(eventId, messageKey, payload, publishedAtUnixMs);
  }
}
