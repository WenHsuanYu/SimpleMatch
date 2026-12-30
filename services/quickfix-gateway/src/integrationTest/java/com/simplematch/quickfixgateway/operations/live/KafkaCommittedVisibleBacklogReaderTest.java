package com.simplematch.quickfixgateway.operations.live;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatus;
import com.simplematch.quickfixgateway.operations.CriticalConsumer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

/** Exercises actual Kafka transaction visibility instead of assuming dense physical offsets. */
@EmbeddedKafka(partitions = 5, topics = "matching.events",
    brokerProperties = {"transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1"})
class KafkaCommittedVisibleBacklogReaderTest {

  @Test
  @Timeout(120)
  void reportsOnlyCommittedVisibleEventsBeyondEachDurableCheckpoint(
      EmbeddedKafkaBroker broker) throws Exception {
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final Map<String, Object> bootstrap = Map.of("bootstrap.servers", broker.getBrokersAsString());
    try (var admin = Admin.create(bootstrap);
        var producer = new KafkaProducer<>(Map.of(
            "bootstrap.servers", broker.getBrokersAsString(),
            "transactional.id", "admission-visibility-" + UUID.randomUUID()),
            new ByteArraySerializer(), new ByteArraySerializer())) {
      producer.initTransactions();
      transaction(producer, topic, false);
      transaction(producer, topic, true);
      transaction(producer, topic, false);
      final String topicId = admin.describeTopics(List.of(topic)).allTopicNames()
          .get(10, TimeUnit.SECONDS).get(topic).topicId().toString();
      final var reader = new KafkaCommittedVisibleBacklogReader(
          admin,
          bootstrap,
          new KafkaCommittedVisibleBacklogReader.TopicTarget(topic, 5),
          Duration.ofSeconds(10));

      final var ends = reader.visibleEnds(Map.of(
          CriticalConsumer.ACCOUNT, status(topicId, Map.of(0, 0L)),
          CriticalConsumer.PERSISTENCE, status(topicId, Map.of(0, 3L)),
          CriticalConsumer.QUICKFIX, status(topicId, Map.of(0, 3L))));

      assertThat(ends.get(CriticalConsumer.ACCOUNT))
          .containsEntry(0, 3L).containsEntry(1, 0L).hasSize(5);
      assertThat(ends.get(CriticalConsumer.PERSISTENCE))
          .containsEntry(0, 3L).containsEntry(4, 0L).hasSize(5);
      assertThat(ends.get(CriticalConsumer.QUICKFIX))
          .containsEntry(0, 3L).hasSize(5);
    }
  }

  @Test
  @Timeout(30)
  void refusesOverlappingScansUntilThePreviousOneExits(EmbeddedKafkaBroker broker)
      throws Exception {
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var bootstrap = Map.<String, Object>of("bootstrap.servers", broker.getBrokersAsString());
    try (var admin = Admin.create(bootstrap)) {
      final var delayedAdmin = spy(admin);
      final var entered = new CountDownLatch(1);
      final var release = new CountDownLatch(1);
      doAnswer(invocation -> {
        entered.countDown();
        if (!release.await(10, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Test did not release the first scan");
        }
        return invocation.callRealMethod();
      }).when(delayedAdmin).describeTopics(anyCollection());
      final String topicId = admin.describeTopics(List.of(topic)).allTopicNames()
          .get(10, TimeUnit.SECONDS).get(topic).topicId().toString();
      final var reader = new KafkaCommittedVisibleBacklogReader(
          delayedAdmin,
          bootstrap,
          new KafkaCommittedVisibleBacklogReader.TopicTarget(topic, 5),
          Duration.ofSeconds(15));
      final var first = CompletableFuture.supplyAsync(
          () -> reader.visibleEnds(allConsumers(topicId)));
      try {
        assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(() -> reader.visibleEnds(allConsumers(topicId)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("already running");
      } finally {
        release.countDown();
      }
      assertThat(first.get(10, TimeUnit.SECONDS)).hasSize(3);
    }
  }

  @Test
  void rejectsObservationPinnedToDifferentTopicInstance(EmbeddedKafkaBroker broker)
      throws Exception {
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final Map<String, Object> bootstrap = Map.of("bootstrap.servers", broker.getBrokersAsString());
    try (var admin = Admin.create(bootstrap)) {
      final var reader = new KafkaCommittedVisibleBacklogReader(
          admin,
          bootstrap,
          new KafkaCommittedVisibleBacklogReader.TopicTarget(topic, 5),
          Duration.ofSeconds(5));
      assertThatThrownBy(() -> reader.visibleEnds(Map.of(
          CriticalConsumer.ACCOUNT, status("different-topic-id", Map.of(0, 0L)),
          CriticalConsumer.PERSISTENCE, status("different-topic-id", Map.of(0, 0L)),
          CriticalConsumer.QUICKFIX, status("different-topic-id", Map.of(0, 0L)))))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("topic identity");
    }
  }

  @Test
  void rejectsCompactedMatchingSource(EmbeddedKafkaBroker broker) throws Exception {
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1)
        .configs(Map.of("cleanup.policy", "compact")));
    final var bootstrap = Map.<String, Object>of("bootstrap.servers", broker.getBrokersAsString());
    try (var admin = Admin.create(bootstrap)) {
      final String topicId = admin.describeTopics(List.of(topic)).allTopicNames()
          .get(10, TimeUnit.SECONDS).get(topic).topicId().toString();
      final var reader = new KafkaCommittedVisibleBacklogReader(
          admin,
          bootstrap,
          new KafkaCommittedVisibleBacklogReader.TopicTarget(topic, 5),
          Duration.ofSeconds(5));
      assertThatThrownBy(() -> reader.visibleEnds(allConsumers(topicId)))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining("delete-only");
    }
  }

  @Test
  void rejectsMissingRetainedPrefixBeforeDurableReplay(EmbeddedKafkaBroker broker)
      throws Exception {
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var bootstrap = Map.<String, Object>of("bootstrap.servers", broker.getBrokersAsString());
    try (var admin = Admin.create(bootstrap);
        var producer = new KafkaProducer<>(bootstrap,
            new ByteArraySerializer(), new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(topic, 0, new byte[] {1}, new byte[] {2}))
          .get(10, TimeUnit.SECONDS);
      admin.deleteRecords(Map.of(new TopicPartition(topic, 0), RecordsToDelete.beforeOffset(1)))
          .all().get(10, TimeUnit.SECONDS);
      final String topicId = admin.describeTopics(List.of(topic)).allTopicNames()
          .get(10, TimeUnit.SECONDS).get(topic).topicId().toString();
      final var reader = new KafkaCommittedVisibleBacklogReader(
          admin,
          bootstrap,
          new KafkaCommittedVisibleBacklogReader.TopicTarget(topic, 5),
          Duration.ofSeconds(5));
      assertThatThrownBy(() -> reader.visibleEnds(allConsumers(topicId)))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining("truncated prefix");
    }
  }

  private static Map<CriticalConsumer, CriticalConsumerOperationalStatus> allConsumers(
      String topicId) {
    final var status = status(topicId, Map.of(0, 0L));
    return Map.of(CriticalConsumer.ACCOUNT, status,
        CriticalConsumer.PERSISTENCE, status, CriticalConsumer.QUICKFIX, status);
  }

  private static CriticalConsumerOperationalStatus status(
      String topicId, Map<Integer, Long> durableNext) {
    return new CriticalConsumerOperationalStatus(
        false, durableNext, Map.of(), Instant.parse("2026-12-07T00:00:00Z"), topicId);
  }

  private static void transaction(KafkaProducer<byte[], byte[]> producer,
      String topic, boolean commit) throws Exception {
    producer.beginTransaction();
    producer.send(new ProducerRecord<>(topic, 0, new byte[] {1}, new byte[] {2}))
        .get(10, TimeUnit.SECONDS);
    if (commit) {
      producer.commitTransaction();
    } else {
      producer.abortTransaction();
    }
  }
}
