package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.operations.live.AdminKafkaAdmissionClient;
import com.simplematch.quickfixgateway.operations.live.KafkaAdmissionSnapshot;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.kafka.KafkaContainer;

/** Kafka 4.4 visibility witness; offset gaps must never be counted as business commands. */
class AdminKafkaVisibilityIntegrationTest {
  @Test
  @Timeout(180)
  void inFlightAndAbortedTransactionsDoNotBecomeCommittedCommands() throws Exception {
    try (var kafka = new KafkaContainer("apache/kafka:4.4.0")
        .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
        .withStartupTimeout(Duration.ofSeconds(90))
        .withLabel("simplematch.issue", "320")
        .withLabel("simplematch.test", "admin-offset-visibility")) {
      kafka.start();
      final String bootstrap = kafka.getBootstrapServers();
      final TopicPartition first = new TopicPartition("matching.commands", 0);
      try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        admin.createTopics(List.of(new NewTopic("matching.commands", 5, (short) 1),
            new NewTopic("matching.events", 5, (short) 1)))
            .all().get(30, TimeUnit.SECONDS);
        final var admissionClient = new AdminKafkaAdmissionClient(
            admin,
            new AdminKafkaAdmissionClient.ExpectedTopics(
                first.topic(), "matching.events", MatchingTopologyProfile.FIVE_PARTITIONS),
            Duration.ofSeconds(5),
            Clock.systemUTC());
        assertThatThrownBy(admissionClient::observeBacklog)
            .isInstanceOf(IllegalStateException.class);
        final Map<TopicPartition, OffsetAndMetadata> fresh = new HashMap<>();
        for (int partition = 0; partition < 5; partition++) {
          fresh.put(new TopicPartition(first.topic(), partition), new OffsetAndMetadata(0));
        }
        admin.alterConsumerGroupOffsets("matching-partition-consumer", fresh)
            .all().get(30, TimeUnit.SECONDS);
        final KafkaAdmissionSnapshot initial = admissionClient.observeBacklog();
        assertThat(initial.offsets().matchingCommittedOffsets()).hasSize(5)
            .allSatisfy((partition, offset) -> assertThat(offset).isZero());
        assertThat(initial.offsets().commandEndOffsets()).hasSize(5)
            .allSatisfy((partition, offset) -> assertThat(offset).isZero());
        try (var producer = producer(bootstrap)) {
          producer.initTransactions();
          producer.beginTransaction();
          producer.send(new ProducerRecord<>(first.topic(), first.partition(),
              new byte[] {1}, new byte[] {2})).get(10, TimeUnit.SECONDS);

          final long uncommittedEnd = end(admin, first, IsolationLevel.READ_UNCOMMITTED);
          assertThat(uncommittedEnd).isEqualTo(1L);
          assertThat(end(admin, first, IsolationLevel.READ_COMMITTED)).isZero();
          final var admission = admissionClient.observeBacklog();
          assertThat(admission.offsets().commandEndOffsets()).containsEntry(0, 0L);
          assertThat(admission.topology().commandTopicId()).isNotBlank();
          assertThat(admission.topology().eventTopicId()).isNotBlank();
          assertThat(admission.topology().commandTopicId())
              .isEqualTo(initial.topology().commandTopicId());
          assertThat(admission.topology().eventTopicId())
              .isEqualTo(initial.topology().eventTopicId());
          assertThat(admission.offsets().matchingCommittedOffsets())
              .isEqualTo(initial.offsets().matchingCommittedOffsets());
          assertLocalAdmissionStaysOpen(initial, admission);

          producer.abortTransaction();
          Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
              assertThat(end(admin, first, IsolationLevel.READ_COMMITTED)).isGreaterThan(0L));
          final long committedVisibleEnd = end(admin, first, IsolationLevel.READ_COMMITTED);
          assertThat(committedVisibleEnd)
              .isEqualTo(end(admin, first, IsolationLevel.READ_UNCOMMITTED));
          try (var consumer = committedConsumer(bootstrap)) {
            consumer.assign(List.of(first));
            consumer.seekToBeginning(List.of(first));
            final long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            do {
              assertThat(consumer.poll(Duration.ofMillis(500)).isEmpty()).isTrue();
            } while (consumer.position(first, Duration.ofSeconds(1)) < committedVisibleEnd
                && System.nanoTime() < deadline);
            assertThat(consumer.position(first, Duration.ofSeconds(1)))
                .isEqualTo(committedVisibleEnd);
            assertThat(consumer.endOffsets(List.of(first)))
                .containsEntry(first, committedVisibleEnd);
          }
        }
      }
    }
  }

  private static void assertLocalAdmissionStaysOpen(KafkaAdmissionSnapshot initial,
      KafkaAdmissionSnapshot admission) {
    // Broker identities and positions are real; other qualification facts are synthetic.
    final Clock clock = mock(Clock.class);
    final var gate = new AdmissionGate();
    final List<OperationAudit> audits = new ArrayList<>();
    final var controller = GatewayOperationalController.local(
        new GatewayAdmissionAutomation(
            gate,
            new OperationalPolicy(
                new OperationalPolicy.AdmissionThresholds(
                    3, Duration.ofSeconds(8), Duration.ofSeconds(30), Duration.ofMinutes(2))),
            ignored -> {},
            clock),
        new TradingSystemStatusEvaluator(MatchingTopologyProfile.FIVE_PARTITIONS,
            Duration.ofSeconds(8), Duration.ofSeconds(30), Duration.ofMinutes(2)),
        audits::add,
        org.mockito.Mockito.mock(DurableIntentReplayService.class));
    for (int before = 3; before > 0; before--) {
      final Instant at = admission.startedAt().minusSeconds(before);
      when(clock.instant()).thenReturn(at);
      controller.report(observation(initial, at, at));
    }
    assertThat(controller.open("operator", "verified visibility baseline").accepted()).isTrue();
    when(clock.instant()).thenReturn(admission.observedAt());
    controller.report(observation(admission, admission.observedAt(), admission.startedAt()));
    assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
    assertThat(audits)
        .noneMatch(audit -> audit.command().operation() == GatewayOperation.PAUSE_NEW_ORDERS);
  }

  private static TradingSystemObservation observation(KafkaAdmissionSnapshot source,
      Instant now, Instant kafkaStartedAt) {
    final var ready = TradingSystemStatusFixtures.readyObservation(now);
    final var capacity = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 0, 0),
        new MatchingNativeCapacity.Ring(1048576, 0, 0), 0, 0, 819201);
    final var partitions = ready.matchingFleet().partitions().stream()
        .map(partition -> new MatchingPartitionStatus(
            partition.owner(),
            partition.state(),
            partition.identity(),
            new MatchingPartitionStatus.Progress(
                true,
                source.offsets().matchingCommittedOffsets().get(partition.owner().partitionId()),
                source.offsets().commandEndOffsets().get(partition.owner().partitionId()),
                Optional.of(capacity)),
            now,
            "READY")).toList();
    return new TradingSystemObservation(ready.riskStatus(),
        new MatchingFleetStatus(partitions, now), ready.criticalConsumers(), new KafkaStatus(
            OperationalComponentState.READY, source.topology(), false, kafkaStartedAt, "READY"));
  }

  private static long end(Admin admin, TopicPartition topic, IsolationLevel isolation)
      throws Exception {
    return admin.listOffsets(Map.of(topic, OffsetSpec.latest()),
        new ListOffsetsOptions(isolation)).all().get(10, TimeUnit.SECONDS).get(topic).offset();
  }

  private static KafkaProducer<byte[], byte[]> producer(String bootstrap) {
    final var config = new Properties();
    config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "b1-inflight-command");
    config.put(ProducerConfig.ACKS_CONFIG, "all");
    return new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
  }

  private static KafkaConsumer<byte[], byte[]> committedConsumer(String bootstrap) {
    final var config = new Properties();
    config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    config.put(ConsumerConfig.GROUP_ID_CONFIG, "b1-offset-visibility");
    config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    return new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
  }
}
