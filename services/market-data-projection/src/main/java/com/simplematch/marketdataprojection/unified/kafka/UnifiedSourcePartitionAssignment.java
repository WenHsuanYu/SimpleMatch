package com.simplematch.marketdataprojection.unified.kafka;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.function.IntToLongFunction;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;

/** Reconciles durable PostgreSQL checkpoints with actual broker boundaries before source seek. */
final class UnifiedSourcePartitionAssignment implements ConsumerAwareRebalanceListener {
  private static final String TOPIC = "matching.events";
  private static final Duration BROKER_TIMEOUT = Duration.ofSeconds(10);
  private final MatchingTopologyProfile topology;
  private final IntToLongFunction durableNextOffset;
  private final Runnable retainedSourceVerifier;

  UnifiedSourcePartitionAssignment(
      MatchingTopologyProfile topology, IntToLongFunction durableNextOffset) {
    this(topology, durableNextOffset, () -> {});
  }

  UnifiedSourcePartitionAssignment(
      MatchingTopologyProfile topology, IntToLongFunction durableNextOffset,
      Runnable retainedSourceVerifier) {
    this.topology = Objects.requireNonNull(topology, "topology");
    this.durableNextOffset = Objects.requireNonNull(durableNextOffset, "durableNextOffset");
    this.retainedSourceVerifier = Objects.requireNonNull(retainedSourceVerifier);
    if (topology != MatchingTopologyProfile.LOCAL_5_400) {
      throw new IllegalStateException("Unified source assignment requires Local 5/400 topology");
    }
  }

  /** A gap, history truncation, or PG offset past broker end must never park a live stale view. */
  @Override
  public void onPartitionsAssigned(
      Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
    // A replaced same-length source log is invisible to beginning/end metadata alone.
    retainedSourceVerifier.run();
    final Map<TopicPartition, Long> beginnings =
        consumer.beginningOffsets(partitions, BROKER_TIMEOUT);
    final Map<TopicPartition, Long> ends = consumer.endOffsets(partitions, BROKER_TIMEOUT);
    for (TopicPartition partition : partitions) {
      requireVerifiedPosition(consumer, partition, beginnings.get(partition), ends.get(partition));
    }
  }

  private void requireVerifiedPosition(
      Consumer<?, ?> consumer, TopicPartition partition, Long start, Long end) {
    requireValidPartition(partition);
    final long checkpoint = durableNextOffset.applyAsLong(partition.partition());
    requireRetainedRange(partition, start, end, checkpoint);
    consumer.seek(partition, checkpoint);
  }

  private void requireValidPartition(TopicPartition partition) {
    if (!TOPIC.equals(partition.topic()) || partition.partition() < 0
        || partition.partition() >= topology.partitionCount()) {
      throw new IllegalStateException("Unified source assigned outside verified topology");
    }
  }

  private static void requireRetainedRange(
      TopicPartition partition, Long start, Long end, long checkpoint) {
    if (start == null || start != 0L || end == null || end < start
        || checkpoint < 0L || checkpoint > end) {
      throw new IllegalStateException(
          "Kafka retained offsets or the PostgreSQL expected-next offset are invalid for "
              + partition + " expectedNext=" + checkpoint + " brokerBegin=" + start
              + " brokerEnd=" + end);
    }
  }
}
