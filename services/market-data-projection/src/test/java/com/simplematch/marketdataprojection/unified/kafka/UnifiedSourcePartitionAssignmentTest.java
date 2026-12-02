package com.simplematch.marketdataprojection.unified.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/** A durable PG checkpoint must be a real position in its retained Kafka partition. */
class UnifiedSourcePartitionAssignmentTest {
  private static final TopicPartition SOURCE = new TopicPartition("matching.events", 0);

  @Test
  void seeksToDurableCheckpointEvenIfKafkaConsumerGroupOffsetWouldBeAhead() {
    try (var broker = broker(0L, 11L)) {
      assignment(7L).onPartitionsAssigned(broker, List.of(SOURCE));
      assertThat(broker.position(SOURCE)).isEqualTo(7L);
    }
  }

  @Test
  void acceptsExactBrokerEndAsCaughtUpButNeverSeeksBeyondEnd() {
    try (var broker = broker(0L, 3L)) {
      assignment(3L).onPartitionsAssigned(broker, List.of(SOURCE));
      assertThat(broker.position(SOURCE)).isEqualTo(3L);
      assertThatThrownBy(() -> assignment(10L).onPartitionsAssigned(broker, List.of(SOURCE)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("expectedNext=10")
          .hasMessageContaining("brokerEnd=3");
      assertThat(broker.position(SOURCE)).isEqualTo(3L);
    }
  }

  @Test
  void rejectsTruncatedHistoryEvenWhenDurableCheckpointIsInRetainedRange() {
    try (var broker = broker(2L, 10L)) {
      assertThatThrownBy(() -> assignment(7L).onPartitionsAssigned(broker, List.of(SOURCE)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("brokerBegin=2");
    }
  }

  @Test
  void rejectsAnyAssignmentOutsideLocalFivePartitionHistory() {
    final TopicPartition invalid = new TopicPartition("matching.events", 5);
    try (var broker = new MockConsumer<Object, Object>(OffsetResetStrategy.EARLIEST)) {
      broker.updateBeginningOffsets(Map.of(invalid, 0L));
      broker.updateEndOffsets(Map.of(invalid, 0L));
      broker.assign(List.of(invalid));
      assertThatThrownBy(() -> assignment(0L).onPartitionsAssigned(broker, List.of(invalid)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("outside verified topology");
    }
  }

  @Test
  void rejectsRecreatedSameLengthHistoryBeforeSeekingOrConsuming() {
    try (var broker = broker(0L, 11L)) {
      final var assignment = new UnifiedSourcePartitionAssignment(
          MatchingTopologyProfile.LOCAL_5_400, ignored -> 7L,
          () -> {
            throw new IllegalStateException("committed prefix differs from retained source");
          });
      assertThatThrownBy(() -> assignment.onPartitionsAssigned(broker, List.of(SOURCE)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("committed prefix differs");
      assertThat(broker.position(SOURCE)).isZero();
    }
  }

  private static UnifiedSourcePartitionAssignment assignment(long checkpoint) {
    return new UnifiedSourcePartitionAssignment(
        MatchingTopologyProfile.LOCAL_5_400, ignored -> checkpoint);
  }

  private static MockConsumer<Object, Object> broker(long earliest, long end) {
    final var result = new MockConsumer<Object, Object>(OffsetResetStrategy.EARLIEST);
    result.updateBeginningOffsets(Map.of(SOURCE, earliest));
    result.updateEndOffsets(Map.of(SOURCE, end));
    result.assign(List.of(SOURCE));
    return result;
  }
}
