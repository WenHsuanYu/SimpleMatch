package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import com.simplematch.quickfixgateway.operations.live.AdminKafkaAdmissionClient;
import com.simplematch.quickfixgateway.operations.live.KafkaAdmissionSnapshot;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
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
        for (int partition = 0; partition < 5; partition++) {
          admin.alterConsumerGroupOffsets("matching-partition-consumer-" + partition,
              Map.of(new TopicPartition(first.topic(), partition), new OffsetAndMetadata(0)))
              .all().get(30, TimeUnit.SECONDS);
        }
        final var admissionClient = new AdminKafkaAdmissionClient(
            admin, first.topic(), "matching.events", Duration.ofSeconds(5),
            Clock.systemUTC(), MatchingTopologyProfile.LOCAL_5_400);
        final KafkaAdmissionSnapshot initial = admissionClient.observe();
        assertThat(initial.matchingCommittedOffsets()).hasSize(5)
            .allSatisfy((partition, offset) -> assertThat(offset).isZero());
        assertThat(initial.commandEndOffsets()).hasSize(5)
            .allSatisfy((partition, offset) -> assertThat(offset).isZero());
        try (var producer = producer(bootstrap)) {
          producer.initTransactions();
          producer.beginTransaction();
          producer.send(new ProducerRecord<>(first.topic(), first.partition(),
              new byte[] {1}, new byte[] {2})).get(10, TimeUnit.SECONDS);

          final long uncommittedEnd = end(admin, first, IsolationLevel.READ_UNCOMMITTED);
          assertThat(uncommittedEnd).isEqualTo(1L);
          assertThat(end(admin, first, IsolationLevel.READ_COMMITTED)).isZero();
          final var admission = admissionClient.observe();
          assertThat(admission.commandEndOffsets()).containsEntry(0, 0L);
          assertThat(admission.commandTopicId()).isNotBlank();
          assertThat(admission.eventsTopicId()).isNotBlank();
          assertThat(admission.commandTopicId()).isEqualTo(initial.commandTopicId());
          assertThat(admission.eventsTopicId()).isEqualTo(initial.eventsTopicId());
          assertThat(admission.matchingCommittedOffsets())
              .isEqualTo(initial.matchingCommittedOffsets());
          assertVisibilityReplay(initial, admission, uncommittedEnd);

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

  private static void assertVisibilityReplay(KafkaAdmissionSnapshot initial,
      KafkaAdmissionSnapshot admission, long uncommittedEnd) {
    // Same broker identities, positions and clock for all arms. The other source
    // facts and three prequalification reports are synthetic, not deployed FIX.
    for (MatchingAdmissionAblationArm arm : MatchingAdmissionAblationArm.values()) {
      final Clock clock = mock(Clock.class);
      final var gate = new GatewayAdmissionGate();
      final List<GatewayOperationAudit> audits = new ArrayList<>();
      final var controller = new GatewayOperationalController(gate,
          new TradingSystemStatusEvaluator(MatchingTopologyProfile.LOCAL_5_400,
              Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2)),
          new GatewayOperationalPolicy(3, Duration.ofSeconds(5), Duration.ofSeconds(30),
              Duration.ofMinutes(2), ZoneOffset.UTC, LocalTime.NOON, false),
          audits::add, ignored -> {}, clock, arm.policy());
      for (int before = 3; before > 0; before--) {
        final Instant at = admission.startedAt().minusSeconds(before);
        when(clock.instant()).thenReturn(at);
        controller.report(observation(initial, 0L, at, at));
      }
      assertThat(controller.open("operator", "same visibility baseline").accepted()).isTrue();
      when(clock.instant()).thenReturn(admission.observedAt());
      final long selectedEnd = arm == MatchingAdmissionAblationArm.A0 ? uncommittedEnd
          : admission.commandEndOffsets().get(0);
      controller.report(observation(admission, selectedEnd,
          admission.observedAt(), admission.startedAt()));
      assertThat(gate.state()).as(arm.name()).isEqualTo(arm == MatchingAdmissionAblationArm.A0
          ? GatewayAdmissionGate.State.NEW_ORDERS_PAUSED : GatewayAdmissionGate.State.OPEN);
      assertThat(audits.stream()
          .filter(audit -> audit.operation() == GatewayOperation.PAUSE_NEW_ORDERS).count())
          .as(arm.name()).isEqualTo(arm == MatchingAdmissionAblationArm.A0 ? 1L : 0L);
    }
  }

  private static TradingSystemObservation observation(KafkaAdmissionSnapshot source,
      long firstEnd, Instant now, Instant kafkaStartedAt) {
    final var ready = TradingSystemStatusFixtures.readyObservation(now);
    final var capacity = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 0, 0),
        new MatchingNativeCapacity.Ring(1048576, 0, 0), 0, 0, 819201);
    final var partitions = ready.matchingFleet().partitions().stream()
        .map(partition -> new MatchingPartitionStatus(partition.partitionId(),
            partition.ownerId(), partition.state(), partition.identity(), true, true,
            source.matchingCommittedOffsets().get(partition.partitionId()),
            partition.partitionId() == 0 ? firstEnd
                : source.commandEndOffsets().get(partition.partitionId()),
            now, "READY", Optional.of(capacity))).toList();
    return new TradingSystemObservation(ready.riskStatus(),
        new MatchingFleetStatus(partitions, now), ready.criticalConsumers(), new KafkaStatus(
            OperationalComponentState.READY, source.commandPartitionCount(),
            source.eventPartitionCount(), false, kafkaStartedAt, "READY",
            source.commandTopicId(), source.eventsTopicId()));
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
