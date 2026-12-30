package com.simplematch.marketdata.store;

import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventTransportValidator;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.marketdata.store.JdbcSourceLedger.Outcome;
import com.simplematch.marketdata.store.JdbcSourceLedger.SourceRecord;
import com.simplematch.proto.v1.matching.MatchingEventType;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.Objects;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;

/** Validated Matching source transitions in a caller-owned PostgreSQL transaction. */
public final class BookProjectionService {
  private final JdbcSourceLedger sourceLedger = new JdbcSourceLedger();
  private final InMemoryOrderBook memoryBook = new InMemoryOrderBook();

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
  public record ApplyResult(Outcome outcome, Optional<BookSnapshot> visibleSnapshot) {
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
   * Replay must use the same Kafka record, never a fresh wall clock.
   */
  public ValidatedBookSource validate(
      ConsumerRecord<byte[], byte[]> record, Generation generation)
      throws InvalidProtocolBufferException {
    Objects.requireNonNull(record, "Kafka source record");
    if (!"matching.events".equals(record.topic())
        || record.timestampType() != TimestampType.CREATE_TIME || record.timestamp() < 0) {
      throw new IllegalArgumentException("A retained matching.events CreateTime is required");
    }
    final var pinned = Objects.requireNonNull(generation, "pinned source generation");
    final var envelope = FinalMatchingEventEnvelope.parse(record.value());
    FinalMatchingEventTransportValidator.requireKafkaRecord(
        record.key(), record.partition(), envelope, pinned.partitionCount());
    final var event = envelope.event();
    if (!supported(event.getEventType())
        || !pinned.tradingSessionId().equals(event.getTradingSessionId())
        || !pinned.artifactDay().equals(LocalDate.parse(
            event.getArtifactIdentity().getTradingDay()))
        || !pinned.artifactSha256().equals(event.getArtifactIdentity().getContentSha256())
        || !pinned.routingAlgorithmVersion().equals(event.getRoutingAlgorithmVersion())) {
      throw new IllegalArgumentException("Unsupported or unpinned Matching Event");
    }
    final var source = new SourceRecord(
        pinned,
        new JdbcSourceLedger.PhysicalOffset(
            record.partition(), record.offset(), event.getSourceInputOffset(), record.timestamp()),
        new JdbcSourceLedger.EventFingerprint(
            envelope.eventIdBytes(), envelope.payloadSha256()));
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

  ApplyResult apply(
      Connection transaction, ValidatedBookSource source, long priorNextOffset)
      throws SQLException {
    Objects.requireNonNull(transaction, "caller transaction");
    Objects.requireNonNull(source, "validated source");
    final Outcome outcome = sourceLedger.append(transaction, source.record, priorNextOffset);
    if (outcome != Outcome.APPENDED) {
      return new ApplyResult(outcome, Optional.empty());
    }
    return new ApplyResult(outcome, JdbcBookProjection.apply(
        transaction, source.record, source.envelope, memoryBook));
  }

  /** Discards in-memory warm-path state when a caller-owned transaction rolls back. */
  void invalidateMemoryState() {
    memoryBook.invalidate();
  }
}
