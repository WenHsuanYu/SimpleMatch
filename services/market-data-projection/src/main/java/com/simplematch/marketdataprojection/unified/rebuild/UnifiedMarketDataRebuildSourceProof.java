package com.simplematch.marketdataprojection.unified.rebuild;

import com.google.protobuf.ByteString;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore.SourceCheckpoint;
import com.simplematch.marketdataprojection.unified.source.UnifiedRetainedEventHistoryVerifier;
import com.simplematch.marketdataprojection.unified.source.UnifiedRetainedEventHistoryVerifier.VerifiedRecord;
import com.simplematch.marketdataprojection.unified.source.UnifiedSourceBoundaryVerifier;
import com.simplematch.marketdataprojection.unified.source.UnifiedSourceHistoryFingerprint;
import com.simplematch.marketdataprojection.unified.source.VerifiedUnifiedSourceBoundary;
import java.util.Objects;
import java.util.Properties;
import java.util.function.IntFunction;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.kafka.core.ConsumerFactory;

/** Independently establishes that the original five-owner history remains reconstructible. */
public final class UnifiedMarketDataRebuildSourceProof {
  private final ConsumerFactory<Object, Object> consumerFactory;
  private final UnifiedSourceBoundaryVerifier verifier;
  private final VerifiedUnifiedSourceBoundary pinned;
  private final UnifiedRetainedEventHistoryVerifier history =
      new UnifiedRetainedEventHistoryVerifier();

  /** Reuses the same source-boundary protocol with fresh isolated Kafka consumers. */
  public UnifiedMarketDataRebuildSourceProof(
      ConsumerFactory<Object, Object> consumerFactory,
      UnifiedSourceBoundaryVerifier verifier,
      VerifiedUnifiedSourceBoundary pinned) {
    this.consumerFactory = Objects.requireNonNull(consumerFactory, "consumerFactory");
    this.verifier = Objects.requireNonNull(verifier, "verifier");
    this.pinned = Objects.requireNonNull(pinned, "pinned");
  }

  /** Rejects missing retention, conflicted five-owner Barriers, and incomplete event data. */
  public void verify() {
    verifyHistory(ignored -> new SourceCheckpoint(0L,
        ByteString.copyFrom(UnifiedSourceHistoryFingerprint.empty())), ignored -> {});
  }

  /** Runs a complete semantic replay in the caller's isolated rollback-only PG transaction. */
  public void verifyAndReplay(
      IntFunction<SourceCheckpoint> durableCheckpoint,
      java.util.function.Consumer<VerifiedRecord> replay) {
    verifyHistory(Objects.requireNonNull(durableCheckpoint), Objects.requireNonNull(replay));
  }

  private void verifyHistory(
      IntFunction<SourceCheckpoint> durableCheckpoint,
      java.util.function.Consumer<VerifiedRecord> replay) {
    final Properties raw = new Properties();
    raw.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    raw.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    try (Consumer<Object, Object> commands =
            consumerFactory.createConsumer(
                "unified-rebuild-verify-commands", null, null, raw);
        Consumer<Object, Object> events =
            consumerFactory.createConsumer(
                "unified-rebuild-verify-events", null, null, raw)) {
      final VerifiedUnifiedSourceBoundary current = verifier.verify(commands, events);
      if (!pinned.tradingSessionId().equals(current.tradingSessionId())
          || !pinned.artifactIdentity().equals(current.artifactIdentity())
          || !pinned.routingAlgorithmVersion().equals(current.routingAlgorithmVersion())
          || !pinned.matchingImageDigest().equals(current.matchingImageDigest())) {
        throw new IllegalStateException(
            "Unified rebuild source history differs from the initially pinned Open Barriers");
      }
      history.verify(events, current, durableCheckpoint, replay);
    }
  }
}
