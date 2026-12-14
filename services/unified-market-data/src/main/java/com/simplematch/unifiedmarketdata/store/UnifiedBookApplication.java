package com.simplematch.unifiedmarketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Outcome;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.SourceRecord;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.Objects;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;

/** Validated Matching source transitions in a caller-owned PostgreSQL transaction. */
public final class UnifiedBookApplication {
  private static final int PARTITIONS = 5;
  private final JdbcUnifiedSourceLedger sourceLedger = new JdbcUnifiedSourceLedger();

  /** An unforgeable pairing of validated Matching event bytes and durable source identity. */
  public static final class ValidatedBookSource {
    private final FinalMatchingEventEnvelope envelope;
    private final SourceRecord record;

    private ValidatedBookSource(FinalMatchingEventEnvelope envelope, SourceRecord record) {
      this.envelope = envelope;
      this.record = record;
    }
  }

  /**
   * Source disposition and any new complete visible view.
   * The caller must commit before distributing this uncommitted view.
   */
  public record ApplyResult(Outcome outcome, Optional<MarketDataSnapshot> visibleSnapshot) {
    /** Requires a source disposition and an explicit optional visible snapshot. */
    public ApplyResult {
      Objects.requireNonNull(outcome, "source outcome");
      Objects.requireNonNull(visibleSnapshot, "visible snapshot");
      if (outcome != Outcome.APPENDED && visibleSnapshot.isPresent()) {
        throw new IllegalArgumentException("A replay cannot produce another public snapshot");
      }
    }
  }

  /**
   * Validates retained source bytes and their immutable Kafka CreateTime timestamp.
   * Rebuild and replay must use the same Kafka record, never a fresh wall clock.
   *
   * @param record an original matching.events Kafka record
   * @param generation previously verified and pinned generation
   * @return validated source for the caller-owned transaction
   * @throws InvalidProtocolBufferException when the original source bytes are malformed
   */
  public ValidatedBookSource validate(
      ConsumerRecord<byte[], byte[]> record, Generation generation)
      throws InvalidProtocolBufferException {
    Objects.requireNonNull(record, "Kafka source record");
    if (!"matching.events".equals(record.topic())
        || record.timestampType() != TimestampType.CREATE_TIME || record.timestamp() < 0) {
      throw new IllegalArgumentException("A retained matching.events CreateTime is required");
    }
    return validate(record.key(), record.value(), record.partition(),
        record.offset(), record.timestamp(), generation);
  }

  /** Internal raw-record seam for targeted source-identity and PostgreSQL regression tests. */
  ValidatedBookSource validate(
      byte[] recordKey, byte[] rawValue, int partition, long offset,
      long observedAtUnixMs, Generation generation) throws InvalidProtocolBufferException {
    final var pinned = Objects.requireNonNull(generation, "pinned source generation");
    final var envelope = FinalMatchingEventEnvelope.parse(rawValue);
    FinalMatchingEventTransportValidator.requireKafkaRecord(
        recordKey, partition, envelope, PARTITIONS);
    final var event = envelope.event();
    if (!supported(event.getEventType())
        || !pinned.tradingSessionId().equals(event.getTradingSessionId())
        || !pinned.artifactDay().equals(LocalDate.parse(
            event.getArtifactIdentity().getTradingDay()))
        || !pinned.artifactSha256().equals(event.getArtifactIdentity().getContentSha256())
        || !pinned.routingAlgorithmVersion().equals(event.getRoutingAlgorithmVersion())) {
      throw new IllegalArgumentException("Unsupported or unpinned Matching Event");
    }
    final var source = new SourceRecord(pinned, partition, offset, envelope.eventIdBytes(),
        envelope.payloadSha256(), event.getSourceInputOffset(), observedAtUnixMs);
    return new ValidatedBookSource(envelope, source);
  }

  private static boolean supported(MatchingEventType type) {
    return switch (type) {
      case MATCHING_EVENT_TYPE_ORDER_RESTED, MATCHING_EVENT_TYPE_TRADE_EXECUTED,
          MATCHING_EVENT_TYPE_ORDER_CANCELLED, MATCHING_EVENT_TYPE_ORDER_EXPIRED -> true;
      default -> false;
    };
  }

  /** Appends source identity and applies Book/latest only when APPENDED; never commits or ACKs. */
  public ApplyResult apply(Connection transaction, ValidatedBookSource source)
      throws SQLException {
    return apply(transaction, source, source.record.offset());
  }

  ApplyResult apply(Connection transaction, ValidatedBookSource source, long priorNextOffset)
      throws SQLException {
    Objects.requireNonNull(transaction, "caller transaction");
    Objects.requireNonNull(source, "validated source");
    final Outcome outcome = sourceLedger.append(transaction, source.record, priorNextOffset);
    if (outcome != Outcome.APPENDED) {
      return new ApplyResult(outcome, Optional.empty());
    }
    return new ApplyResult(outcome, JdbcUnifiedBookProjection.apply(
        transaction, source.record, source.envelope));
  }
}
