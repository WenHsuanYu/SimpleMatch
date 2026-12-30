package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.matching.CommandHeader;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.test.KafkaClusterTestKit;
import org.apache.kafka.common.test.TestKitNodes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.ThrowingConsumer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Exercises physical Kafka bytes and the real observer HTTP endpoint in a five-partition lab. */
@EmbeddedKafka(partitions = 5, topics = {"matching.commands", "matching.events"},
    brokerProperties = {"transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1"})
class KafkaRawEventPageTest {
  private static final String SESSION = "2026-08-17-regular";
  private final ObjectMapper json = new ObjectMapper();

  @Test
  @Timeout(60)
  void commandWitnessRejectsLostObservationHistory(EmbeddedKafkaBroker broker) throws Exception {
    final String topic = "rm1-command-history";
    final String key = "0198a111-0000-7000-8000-0000000000bb";
    final byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
    final byte[] payload = MatchingCommand.newBuilder()
        .setHeader(CommandHeader.newBuilder().setCommandId(key).setPartitionId(4))
        .build().toByteArray();
    try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            broker.getBrokersAsString()));
        var producer = new KafkaProducer<byte[], byte[]>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()))) {
      admin.createTopics(List.of(new NewTopic(topic, 5, (short) 1)))
          .all().get(15, TimeUnit.SECONDS);
      try (var probe = new KafkaMatchingCommandProbe(broker.getBrokersAsString(),
          topic, UUID.randomUUID().toString())) {
        final var before = probe.snapshotEndOffsets();
        producer.send(new ProducerRecord<>(topic, 4, keyBytes, payload)).get(15, TimeUnit.SECONDS);
        final var unrelated = MatchingCommand.newBuilder()
            .setHeader(CommandHeader.newBuilder().setCommandId("unrelated").setPartitionId(4))
            .build().toByteArray();
        producer.send(new ProducerRecord<>(topic, 4,
            "unrelated".getBytes(StandardCharsets.UTF_8), unrelated)).get(15, TimeUnit.SECONDS);
        producer.send(new ProducerRecord<>(topic, 4, keyBytes, payload)).get(15, TimeUnit.SECONDS);
        final var observed = probe.awaitCommand(key, 4, before, Duration.ofSeconds(10));
        assertThat(observed.physicalDeliveryCount()).isEqualTo(2);
        assertThat(observed.offset()).isEqualTo(before.get(4));

        final var wrongKey = probe.snapshotEndOffsets();
        producer.send(new ProducerRecord<>(topic, 4, keyBytes, payload)).get(15, TimeUnit.SECONDS);
        producer.send(new ProducerRecord<>(topic, 4,
            "foreign-key".getBytes(StandardCharsets.UTF_8), payload)).get(15, TimeUnit.SECONDS);
        assertThatThrownBy(() -> probe.awaitCommand(key, 4, wrongKey, Duration.ofSeconds(10)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("key");

        final var transactionBoundary = probe.snapshotEndOffsets();
        try (var transactional = new KafkaProducer<byte[], byte[]>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "rm1-command-" + UUID.randomUUID()))) {
          transactional.initTransactions();
          transactional.beginTransaction();
          transactional.send(new ProducerRecord<>(topic, 4, keyBytes, payload))
              .get(15, TimeUnit.SECONDS);
          transactional.abortTransaction();
          transactional.beginTransaction();
          transactional.send(new ProducerRecord<>(topic, 4, keyBytes, payload))
              .get(15, TimeUnit.SECONDS);
          transactional.commitTransaction();
        }
        assertThat(probe.awaitCommand(key, 4, transactionBoundary, Duration.ofSeconds(10))
            .physicalDeliveryCount()).isOne();

        final var wrongPartition = probe.snapshotEndOffsets();
        producer.send(new ProducerRecord<>(topic, 3, keyBytes, payload)).get(15, TimeUnit.SECONDS);
        assertThatThrownBy(() -> probe.awaitCommand(key, 4, wrongPartition, Duration.ofSeconds(10)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("partition");

        final var conflicting = probe.snapshotEndOffsets();
        final byte[] changed = MatchingCommand.newBuilder()
            .setHeader(CommandHeader.newBuilder().setCommandId(key).setPartitionId(3))
            .build().toByteArray();
        producer.send(new ProducerRecord<>(topic, 4, keyBytes, payload)).get(15, TimeUnit.SECONDS);
        producer.send(new ProducerRecord<>(topic, 4, keyBytes, changed)).get(15, TimeUnit.SECONDS);
        assertThatThrownBy(() -> probe.awaitCommand(key, 4, conflicting, Duration.ofSeconds(10)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("different payload");
        assertThatThrownBy(() -> probe.awaitCommand("missing", 4, probe.snapshotEndOffsets(),
            Duration.ofSeconds(1))).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("deadline expired");

        // A surviving matching command cannot prove that the missing prefix was conflict-free.
        admin.deleteRecords(Map.of(new TopicPartition(topic, 4),
            RecordsToDelete.beforeOffset(before.get(4) + 1))).all().get(15, TimeUnit.SECONDS);
        assertThatThrownBy(() -> probe.awaitCommand(key, 4, before, Duration.ofSeconds(10)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("observation history was lost");
      }
    }
  }

  @Test
  @Timeout(60)
  void rejectsDeadlineAfterFirstMatchBeforeFrozenDrainCompletes(
      EmbeddedKafkaBroker broker) throws Exception {
    final String topic = "rm1-command-incomplete-drain";
    final byte[] key = "command".getBytes(StandardCharsets.UTF_8);
    final byte[] payload = MatchingCommand.newBuilder()
        .setHeader(CommandHeader.newBuilder().setCommandId("command").setPartitionId(4))
        .build().toByteArray();
    try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
            broker.getBrokersAsString()));
        var producer = new KafkaProducer<byte[], byte[]>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()))) {
      admin.createTopics(List.of(new NewTopic(topic, 5, (short) 1)))
          .all().get(15, TimeUnit.SECONDS);
      try (var observer = new KafkaRecordObserver(broker.getBrokersAsString(), topic,
          UUID.randomUUID().toString())) {
        final var before = observer.snapshotEndOffsets();
        // Default max.poll.records is 500: at record 501 a first-match boundary
        // has already been frozen, and at least one physical record remains.
        final var sends = new ArrayList<Future<RecordMetadata>>();
        for (int i = 0; i < 1001; i++) {
          sends.add(producer.send(new ProducerRecord<>(topic, 4, key, payload)));
        }
        for (var send : sends) {
          send.get(15, TimeUnit.SECONDS);
        }
        assertThat(observer.snapshotEndOffsets().get(4)).isEqualTo(1001L);
        final var seen = new AtomicInteger();
        assertThatThrownBy(() -> observer.collectMatches(record -> {
          if (seen.incrementAndGet() == 501) {
            try {
              Thread.sleep(Duration.ofSeconds(6));
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException("Interrupted fault probe", interrupted);
            }
          }
          return true;
        }, before, Duration.ofSeconds(5)))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("deadline expired");
        assertThat(seen.get()).isGreaterThanOrEqualTo(501).isLessThan(1001);
      }
    }
  }

  @Test
  @Timeout(90)
  void observesBoundedRealPagesAndFailsClosedOnCorruptKafkaRecords(
      EmbeddedKafkaBroker broker) throws Exception {
    final var first = event(4, "0198a111-0000-7000-8000-000000000001");
    final var another = event(0, "0198a111-0000-7000-8000-000000000002");
    final var corruptKey = event(3, "0198a111-0000-7000-8000-000000000003");
    final var corruptPayload = event(2, "0198a111-0000-7000-8000-000000000004");
    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()))) {
      send(producer, 4, first.getEventId().toByteArray(), first.toByteArray());
      send(producer, 4, first.getEventId().toByteArray(), first.toByteArray());
      send(producer, 0, another.getEventId().toByteArray(), another.toByteArray());
      send(producer, 3, new byte[32], corruptKey.toByteArray());
      send(producer, 2, corruptPayload.getEventId().toByteArray(), new byte[] {1, 2, 3});
    }

    final var session = new AdminKafkaObservationSession(
        broker.getBrokersAsString(), "matching.commands", "matching.events", 5000);
    try (var server = new KafkaObservationHttpServer(session, 0);
        var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
      server.start();
      final URI endpoint = URI.create("http://127.0.0.1:" + server.port()
          + "/matching-events-page");
      final var ends = session.captureLogEndPositions().matchingEvents();
      assertThat(ends.partitions()).hasSize(5);
      assertThat(ends.partitions().get(4).offset()).isEqualTo(2L);
      try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
          broker.getBrokersAsString()))) {
        final var id = admin.describeTopics(List.of("matching.events")).allTopicNames()
            .get(15, TimeUnit.SECONDS).get("matching.events").topicId();
        assertThat(session.captureLogEndPositions().matchingEventsTopicId())
            .isEqualTo(id.toString());
      }

      final JsonNode firstPage = page(client, endpoint, pageRequest(4, 0, 2, 1));
      assertThat(firstPage.path("topic").asString()).isEqualTo("matching.events");
      assertThat(firstPage.path("nextOffset").asLong()).isEqualTo(1L);
      final JsonNode initial = firstPage.path("records").get(0);
      assertThat(firstPage.path("records").size()).isEqualTo(1);
      assertThat(initial.path("partition").asInt()).isEqualTo(4);
      assertThat(initial.path("offset").asLong()).isZero();
      assertThat(initial.path("recordKeyHex").asString())
          .isEqualTo(HexFormat.of().formatHex(first.getEventId().toByteArray()));
      assertThat(initial.path("eventIdHex").asString())
          .isEqualTo(initial.path("recordKeyHex").asString());
      assertThat(initial.path("payloadSha256").asString())
          .isEqualTo(HexFormat.of().formatHex(
              FinalMatchingEventEnvelope.sha256(first.toByteArray())));
      assertThat(initial.path("sourceInputOffset").asLong()).isEqualTo(10L);

      final JsonNode repeated = page(client, endpoint, pageRequest(4, 1, 2, 1));
      assertThat(repeated.path("nextOffset").asLong()).isEqualTo(2L);
      assertThat(repeated.path("records").get(0).path("eventIdHex").asString())
          .isEqualTo(initial.path("eventIdHex").asString());
      assertThat(repeated.path("records").get(0).path("offset").asLong()).isEqualTo(1L);

      assertThat(page(client, endpoint, pageRequest(1, 0, 0, 128)).path("records").size()).isZero();
      assertThat(page(client, endpoint, pageRequest(0, 0, 1, 128)).path("nextOffset").asLong())
          .isEqualTo(1L);
      for (int partition : new int[] {2, 3}) {
        assertThat(status(client, endpoint, pageRequest(partition, 0, 1, 1))).isEqualTo(503);
      }
      assertThat(status(client, endpoint, pageRequest(1, 0, 1, 1))).isEqualTo(503);
      verifyTransactionalPages(broker, session, client, endpoint);
      try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
          broker.getBrokersAsString()))) {
        admin.deleteRecords(Map.of(new TopicPartition("matching.events", 4),
            RecordsToDelete.beforeOffset(1L))).all().get(15, TimeUnit.SECONDS);
      }
      assertThat(status(client, endpoint, pageRequest(4, 0, 2, 1))).isEqualTo(503);
      verifyRetainedSourceIdentity(broker, client, endpoint);
    }
  }

  private void verifyRetainedSourceIdentity(
      EmbeddedKafkaBroker broker, HttpClient client, URI endpoint) throws Exception {
    try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
        broker.getBrokersAsString()))) {
      final var resource =
          new ConfigResource(ConfigResource.Type.TOPIC, "matching.events");
      admin.incrementalAlterConfigs(Map.of(resource, List.of(new AlterConfigOp(
          new ConfigEntry("cleanup.policy", "compact"), AlterConfigOp.OpType.SET))))
          .all().get(15, TimeUnit.SECONDS);
      await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(
          admin.describeConfigs(List.of(resource)).all().get(5, TimeUnit.SECONDS)
              .get(resource).get("cleanup.policy").value()).isEqualTo("compact"));
      assertThat(status(client, endpoint, pageRequest(0, 0, 1, 1))).isEqualTo(503);

      final var originalId = admin.describeTopics(List.of("matching.events")).allTopicNames()
          .get(15, TimeUnit.SECONDS).get("matching.events").topicId();
      admin.deleteTopics(List.of("matching.events")).all().get(15, TimeUnit.SECONDS);
      await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(
          admin.listTopics().names().get(5, TimeUnit.SECONDS)).doesNotContain("matching.events"));
      admin.createTopics(List.of(new NewTopic("matching.events", 5, (short) 1)
          .configs(Map.of("cleanup.policy", "delete")))).all().get(15, TimeUnit.SECONDS);
      // Topic creation can complete before every metadata lookup can resolve
      // the replacement. Wait for its distinct identity, not just its name.
      await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(
          admin.describeTopics(List.of("matching.events")).allTopicNames()
              .get(5, TimeUnit.SECONDS).get("matching.events").topicId())
          .isNotEqualTo(originalId));
      assertThat(status(client, endpoint, pageRequest(0, 0, 0, 1))).isEqualTo(503);
    }
  }

  private void verifyTransactionalPages(EmbeddedKafkaBroker broker,
      AdminKafkaObservationSession session, HttpClient client, URI endpoint) throws Exception {
    final var aborted = event(1, "0198a111-0000-7000-8000-000000000005");
    final var first = event(1, "0198a111-0000-7000-8000-000000000006");
    final var second = event(1, "0198a111-0000-7000-8000-000000000007");
    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.TRANSACTIONAL_ID_CONFIG, "raw-event-page-" + UUID.randomUUID()))) {
      producer.initTransactions();
      producer.beginTransaction();
      send(producer, 1, aborted.getEventId().toByteArray(), aborted.toByteArray());
      producer.abortTransaction();
      await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(
          session.captureLogEndPositions().matchingEvents().partitions().get(1).offset())
          .isEqualTo(2L));
      final JsonNode abortedPage = page(client, endpoint, pageRequest(1, 0, 2, 128));
      assertThat(abortedPage.path("records").size()).isZero();
      assertThat(abortedPage.path("nextOffset").asLong()).isEqualTo(2L);

      producer.beginTransaction();
      send(producer, 1, first.getEventId().toByteArray(), first.toByteArray());
      producer.commitTransaction();
      producer.beginTransaction();
      send(producer, 1, second.getEventId().toByteArray(), second.toByteArray());
      producer.commitTransaction();
      await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(
          session.captureLogEndPositions().matchingEvents().partitions().get(1).offset())
          .isEqualTo(6L));
      final JsonNode firstPage = page(client, endpoint, pageRequest(1, 0, 6, 1));
      assertPageRecord(firstPage, first, 2L, 3L);
      final JsonNode secondPage = page(client, endpoint, pageRequest(1, 3, 6, 1));
      assertPageRecord(secondPage, second, 4L, 5L);
      final JsonNode markerPage = page(client, endpoint, pageRequest(1, 5, 6, 1));
      assertThat(markerPage.path("records").size()).isZero();
      assertThat(markerPage.path("nextOffset").asLong()).isEqualTo(6L);
      final JsonNode wholePage = page(client, endpoint, pageRequest(1, 0, 6, 128));
      assertThat(wholePage.path("records").size()).isEqualTo(2);
      assertThat(wholePage.path("records").get(0).path("offset").asLong()).isEqualTo(2L);
      assertThat(wholePage.path("records").get(1).path("offset").asLong()).isEqualTo(4L);
      assertThat(wholePage.path("nextOffset").asLong()).isEqualTo(6L);
    }
  }

  private static void assertPageRecord(
      JsonNode page, MatchingEvent event, long offset, long nextOffset) {
    assertThat(page.path("records").size()).isEqualTo(1);
    assertThat(page.path("records").get(0).path("offset").asLong()).isEqualTo(offset);
    assertThat(page.path("records").get(0).path("eventIdHex").asString())
        .isEqualTo(HexFormat.of().formatHex(event.getEventId().toByteArray()));
    assertThat(page.path("records").get(0).path("recordKeyHex").asString())
        .isEqualTo(HexFormat.of().formatHex(event.getEventId().toByteArray()));
    assertThat(page.path("records").get(0).path("payloadSha256").asString())
        .isEqualTo(HexFormat.of().formatHex(
            FinalMatchingEventEnvelope.sha256(event.toByteArray())));
    assertThat(page.path("nextOffset").asLong()).isEqualTo(nextOffset);
  }

  @Test
  @Timeout(90)
  void requiresStableCommittedPositionsAcrossPendingAbortAndCommit(
      EmbeddedKafkaBroker broker) throws Exception {
    final String bootstrap = broker.getBrokersAsString();
    final String group = "matching-partition-consumer";
    final var partition = new TopicPartition("matching.commands", 0);
    // The session resource also guards server construction failure; Kafka close is idempotent.
    try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        var consumer = new KafkaConsumer<byte[], byte[]>(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ConsumerConfig.GROUP_ID_CONFIG, group,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class));
        var producer = new KafkaProducer<byte[], byte[]>(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
            ProducerConfig.TRANSACTIONAL_ID_CONFIG, "observer-offset-" + UUID.randomUUID()));
        var session = new AdminKafkaObservationSession(
            bootstrap, "matching.commands", "matching.events", 5000);
        var server = new KafkaObservationHttpServer(session, 0);
        var client = HttpClient.newHttpClient()) {
      server.start();
      final var endpoint = URI.create(
          "http://127.0.0.1:" + server.port() + "/matching-committed-positions");
      consumer.assign(List.of(partition));
      final var metadata = consumer.groupMetadata();
      seedMatchingPositions(admin, "matching.commands");
      producer.initTransactions();
      producer.beginTransaction();
      producer.send(new ProducerRecord<>("matching.commands", 0, new byte[] {1},
          new byte[] {2})).get(15, TimeUnit.SECONDS);
      producer.commitTransaction();
      assertThat(session.captureMatchingCommittedPositions().partitions().getFirst()
          .committedOffset()).isZero();

      producer.beginTransaction();
      producer.sendOffsetsToTransaction(Map.of(partition, new OffsetAndMetadata(1)), metadata);
      assertThatThrownBy(session::captureMatchingCommittedPositions)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("missing committed position for " + group);
      final var unavailable = client.send(
          HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(10))
              .POST(HttpRequest.BodyPublishers.noBody()).build(),
          HttpResponse.BodyHandlers.ofString());
      assertThat(unavailable.statusCode()).isEqualTo(503);
      assertThat(unavailable.headers().firstValue("Retry-After")).contains("0");
      producer.abortTransaction();
      assertThat(session.captureMatchingCommittedPositions().partitions().getFirst()
          .committedOffset()).isZero();

      producer.beginTransaction();
      producer.sendOffsetsToTransaction(Map.of(partition, new OffsetAndMetadata(1)), metadata);
      producer.commitTransaction();
      assertThat(session.captureMatchingCommittedPositions().partitions().getFirst()
          .committedOffset()).isEqualTo(1);
      assertThat(session.captureMatchingCommittedPositions().partitions())
          .extracting(KafkaObservationSession.PartitionCommittedOffset::committedOffset)
          .containsExactly(1L, 0L, 0L, 0L, 0L);
      admin.deleteConsumerGroupOffsets(group,
          Set.of(new TopicPartition("matching.commands", 4)))
          .all().get(15, TimeUnit.SECONDS);
      assertThatThrownBy(session::captureMatchingCommittedPositions)
          .isInstanceOf(KafkaObservationSession.StablePositionsUnavailable.class);
      admin.alterConsumerGroupOffsets(group,
          Map.of(new TopicPartition("matching.events", 0), new OffsetAndMetadata(0)))
          .all().get(15, TimeUnit.SECONDS);
      assertThatThrownBy(session::captureMatchingCommittedPositions)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("unexpected committed positions");
    }
  }

  @Test
  @Timeout(90)
  void replaysExactlyBoundedPagesAcrossObserverRestart() throws Throwable {
    withIsolatedBroker(this::verifyBoundedPagesAfterRestart);
  }

  @Test
  @Timeout(90)
  void rejectsCommandTopicReplacementAcrossAllCommandOperations() throws Throwable {
    withIsolatedBroker(KafkaRawEventPageTest::verifyCommandTopicReplacement);
  }

  @Test
  @Timeout(90)
  @SuppressWarnings("try")
  void preservesCommittedPagesAcrossActualLeaderFailover() throws Exception {
    // Isolate data-leader failure from controller-quorum failure.
    final var nodes = new TestKitNodes.Builder().setCombined(false)
        .setNumBrokerNodes(3).setNumControllerNodes(1).build();
    try (var cluster = new KafkaClusterTestKit.Builder(nodes)
        .setConfigProp("min.insync.replicas", "2")
        .setConfigProp("transaction.state.log.replication.factor", "3")
        .setConfigProp("transaction.state.log.min.isr", "2")
        .setConfigProp("controlled.shutdown.enable", "false")
        .build()) {
      cluster.format();
      cluster.startup();
      cluster.waitForReadyBrokers();
      final String bootstrap = cluster.bootstrapServers();
      try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
          bootstrap))) {
        admin.createTopics(List.of(new NewTopic("matching.commands", 5, (short) 3),
            new NewTopic("matching.events", 5, (short) 3)))
            .all().get(15, TimeUnit.SECONDS);
      }
      verifyLeaderFailover(cluster, bootstrap);
    }
  }

  private static void withIsolatedBroker(ThrowingConsumer<EmbeddedKafkaBroker> verify)
      throws Throwable {
    final var broker = new EmbeddedKafkaKraftBroker(1, 5, "matching.commands", "matching.events");
    final String embeddedProperty = EmbeddedKafkaBroker.SPRING_EMBEDDED_KAFKA_BROKERS;
    final String bootstrapProperty = "spring.kafka.bootstrap-servers";
    final String previousEmbedded = System.getProperty(embeddedProperty);
    final String previousBootstrap = System.getProperty(bootstrapProperty);
    try {
      broker.afterPropertiesSet();
      verify.accept(broker);
    } finally {
      try {
        broker.destroy();
      } finally {
        restoreProperty(embeddedProperty, previousEmbedded);
        restoreProperty(bootstrapProperty, previousBootstrap);
      }
    }
  }

  private static void restoreProperty(String key, String previous) {
    if (previous == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, previous);
    }
  }

  private static void verifyCommandTopicReplacement(EmbeddedKafkaBroker broker) throws Exception {
    final String bootstrap = broker.getBrokersAsString();
    final String topic = "matching.commands";
    try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        var session = new AdminKafkaObservationSession(bootstrap, topic, "matching.events", 5000);
        var server = new KafkaObservationHttpServer(session, 0);
        var client = HttpClient.newHttpClient()) {
      server.start();
      final var originalId = admin.describeTopics(List.of(topic)).allTopicNames()
          .get(15, TimeUnit.SECONDS).get(topic).topicId();
      final var before = session.captureLogEndPositions().matchingCommands();
      seedMatchingPositions(admin, topic);
      final var committed = session.captureMatchingCommittedPositions();
      final var after = new KafkaObservationSession.TopicEndPositions(topic,
          before.partitions().stream()
              .map(position -> new KafkaObservationSession.PartitionEndOffset(
                  position.partition(), position.offset() + 1)).toList());
      final var expectation = new KafkaObservationSession.CloseBarrierExpectation(
          SESSION, "2026-08-17", "a".repeat(64), "stable-least-loaded-v1", before, after);

      admin.deleteTopics(List.of(topic)).all().get(15, TimeUnit.SECONDS);
      await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(
          admin.listTopics().names().get(5, TimeUnit.SECONDS)).doesNotContain(topic));
      admin.createTopics(List.of(new NewTopic(topic, 5, (short) 1)))
          .all().get(15, TimeUnit.SECONDS);
      await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(
          admin.describeTopics(List.of(topic)).allTopicNames().get(5, TimeUnit.SECONDS)
              .get(topic).topicId()).isNotEqualTo(originalId));
      seedMatchingPositions(admin, topic);
      try (var replacement = new AdminKafkaObservationSession(
          bootstrap, topic, "matching.events", 5000)) {
        assertThat(replacement.captureLogEndPositions().matchingCommands()).isEqualTo(before);
        assertThat(replacement.captureMatchingCommittedPositions()).isEqualTo(committed);
      }

      assertThatThrownBy(session::captureLogEndPositions)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Matching command topic instance changed");
      assertThatThrownBy(session::captureMatchingCommittedPositions)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Matching command topic instance changed");
      assertThatThrownBy(session::verifyInitialOpenBarriers)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Matching command topic instance changed");
      assertThatThrownBy(() -> session.verifyCloseBarriers(expectation))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Matching command topic instance changed");
      final var endpoint = URI.create(
          "http://127.0.0.1:" + server.port() + "/matching-committed-positions");
      final var response = client.send(
          HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(10))
              .POST(HttpRequest.BodyPublishers.noBody()).build(),
          HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).isEqualTo(503);
      assertThat(response.headers().firstValue("Retry-After")).isEmpty();
    }
  }

  private static void seedMatchingPositions(Admin admin, String topic) throws Exception {
    final var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
    for (int index = 0; index < 5; index++) {
      offsets.put(new TopicPartition(topic, index), new OffsetAndMetadata(0));
    }
    admin.alterConsumerGroupOffsets("matching-partition-consumer", offsets)
        .all().get(15, TimeUnit.SECONDS);
  }

  private void verifyLeaderFailover(KafkaClusterTestKit cluster, String bootstrap)
      throws Exception {
    final String topic = "matching.events";
    final var aborted = event(4, "0198a111-0000-7000-8000-000000000005");
    final var committed = event(4, "0198a111-0000-7000-8000-000000000006");
    final var another = event(0, "0198a111-0000-7000-8000-000000000007");
    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.ACKS_CONFIG, "all",
        ProducerConfig.TRANSACTIONAL_ID_CONFIG, "leader-failover-" + UUID.randomUUID()))) {
      producer.initTransactions();
      producer.beginTransaction();
      send(producer, 4, aborted.getEventId().toByteArray(), aborted.toByteArray());
      producer.abortTransaction();
      producer.beginTransaction();
      send(producer, 4, committed.getEventId().toByteArray(), committed.toByteArray());
      send(producer, 0, another.getEventId().toByteArray(), another.toByteArray());
      producer.commitTransaction();
    }

    try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
        var session = new AdminKafkaObservationSession(
            bootstrap, "matching.commands", topic, 5000);
        var server = new KafkaObservationHttpServer(session, 0);
        var client = HttpClient.newHttpClient()) {
      server.start();
      final var endpoint =
          URI.create("http://127.0.0.1:" + server.port() + "/matching-events-page");
      await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
        final var ends = session.captureLogEndPositions().matchingEvents().partitions();
        assertThat(ends.get(4).offset()).isEqualTo(4L);
        assertThat(ends.getFirst().offset()).isEqualTo(2L);
      });
      final var before = session.captureLogEndPositions();
      final var abortedPage = page(client, endpoint, pageRequest(4, 0, 2, 128));
      assertThat(abortedPage.path("records")).isEmpty();
      assertThat(abortedPage.path("nextOffset").asLong()).isEqualTo(2L);
      final var committedPage = page(client, endpoint, pageRequest(4, 0, 4, 128));
      assertPageRecord(committedPage, committed, 2L, 4L);
      final var otherPage = page(client, endpoint, pageRequest(0, 0, 2, 128));
      assertPageRecord(otherPage, another, 0L, 2L);

      final var descriptions = admin.describeTopics(List.of("matching.commands", topic))
          .allTopicNames().get(5, TimeUnit.SECONDS);
      final var description = descriptions.get(topic);
      final var partition = description.partitions().get(4);
      assertThat(partition.partition()).isEqualTo(4);
      assertThat(partition.replicas()).hasSize(3);
      assertThat(partition.isr()).containsExactlyInAnyOrderElementsOf(partition.replicas());
      final int originalLeader = partition.leader().id();
      Objects.requireNonNull(cluster.brokers().get(originalLeader)).shutdown();

      await().atMost(Duration.ofSeconds(20))
          .ignoreExceptionsMatching(KafkaRawEventPageTest::isMetadataRetryable)
          .until(() -> {
            final var current = admin.describeTopics(List.of("matching.commands", topic))
                .allTopicNames().get(5, TimeUnit.SECONDS);
            assertThat(current).containsOnlyKeys("matching.commands", topic);
            current.forEach((name, observed) -> {
              assertThat(observed.topicId()).isEqualTo(descriptions.get(name).topicId());
              assertThat(observed.partitions()).hasSize(5);
            });
            return current.values().stream().flatMap(observed -> observed.partitions().stream())
                .allMatch(info -> info.leader() != null && info.leader().id() != originalLeader
                    && info.isr().size() == 2 && info.isr().contains(info.leader())
                    && info.isr().stream().map(Node::id).noneMatch(id -> id == originalLeader));
          });
      // The observer has its own Admin metadata cache; preserve its identity and retry only
      // bounded transient metadata failures, never a changed topic or different offset.
      final var recovered = await().atMost(Duration.ofSeconds(20)).ignoreExceptionsMatching(error ->
          error instanceof IllegalStateException && isMetadataRetryable(error.getCause()))
          .until(session::captureLogEndPositions, Objects::nonNull);
      assertThat(recovered).isEqualTo(before);
      assertThat(page(client, endpoint, pageRequest(4, 0, 2, 128))).isEqualTo(abortedPage);
      assertThat(page(client, endpoint, pageRequest(4, 0, 4, 128))).isEqualTo(committedPage);
      assertThat(page(client, endpoint, pageRequest(0, 0, 2, 128))).isEqualTo(otherPage);

      // Losing every data broker must not look like an absent stable consumer position.
      for (var broker : cluster.brokers().entrySet()) {
        if (broker.getKey() != originalLeader) {
          broker.getValue().shutdown();
        }
      }
      final var committedEndpoint = URI.create(
          "http://127.0.0.1:" + server.port() + "/matching-committed-positions");
      final var unavailable = client.send(HttpRequest.newBuilder(committedEndpoint)
          .timeout(Duration.ofSeconds(10)).POST(HttpRequest.BodyPublishers.noBody()).build(),
          HttpResponse.BodyHandlers.ofString());
      assertThat(unavailable.statusCode()).isEqualTo(503);
      assertThat(unavailable.headers().firstValue("Retry-After")).isEmpty();
      final var unavailablePage = request(client, endpoint, pageRequest(4, 0, 4, 128));
      assertThat(unavailablePage.statusCode()).isEqualTo(503);
      assertThat(unavailablePage.headers().firstValue("Retry-After")).isEmpty();
    }
  }

  private static boolean isMetadataRetryable(Throwable error) {
    return error instanceof TimeoutException
        || error instanceof RetriableException
        || (error instanceof ExecutionException && error.getCause() instanceof RetriableException);
  }

  private void verifyBoundedPagesAfterRestart(EmbeddedKafkaBroker broker) throws Exception {
    final int recordCount = 129;
    final var identities = new ArrayList<String>(recordCount);
    try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()))) {
      for (int index = 0; index < recordCount; index++) {
        final String commandId = UUID.nameUUIDFromBytes(
            ("physical-page-" + index).getBytes(StandardCharsets.UTF_8)).toString();
        final var envelope = event(4, commandId);
        identities.add(HexFormat.of().formatHex(envelope.getEventId().toByteArray()));
        send(producer, 4, envelope.getEventId().toByteArray(), envelope.toByteArray());
      }
    }

    try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
      verifyObserverPages(broker, identities, recordCount, client);
    }
  }

  private void verifyObserverPages(EmbeddedKafkaBroker broker, List<String> identities,
      int recordCount, HttpClient client) throws Exception {
    final JsonNode frozenPage;
    try (var session = new AdminKafkaObservationSession(
            broker.getBrokersAsString(), "matching.commands", "matching.events", 5000);
        var server = new KafkaObservationHttpServer(session, 0)) {
      server.start();
      final var endpoint = URI.create("http://127.0.0.1:" + server.port()
          + "/matching-events-page");
      frozenPage = page(client, endpoint, pageRequest(4, 0, recordCount, 128));
      assertThat(frozenPage.path("records")).hasSize(128);
      assertThat(frozenPage.path("nextOffset").asLong()).isEqualTo(128);
      for (int index = 0; index < 128; index++) {
        assertThat(frozenPage.path("records").get(index).path("offset").asLong())
            .isEqualTo(index);
        assertThat(frozenPage.path("records").get(index).path("eventIdHex").asString())
            .isEqualTo(identities.get(index));
      }
    }

    try (var session = new AdminKafkaObservationSession(
            broker.getBrokersAsString(), "matching.commands", "matching.events", 5000);
        var server = new KafkaObservationHttpServer(session, 0)) {
      server.start();
      final var endpoint = URI.create("http://127.0.0.1:" + server.port()
          + "/matching-events-page");
      final var replay = page(client, endpoint, pageRequest(4, 0, recordCount, 128));
      assertThat(replay).isEqualTo(frozenPage);
      final var finalPage = page(client, endpoint, pageRequest(4, 128, recordCount, 128));
      assertThat(finalPage.path("records")).hasSize(1);
      assertThat(finalPage.path("nextOffset").asLong()).isEqualTo(recordCount);
      assertThat(finalPage.path("records").get(0).path("offset").asLong()).isEqualTo(128);
      assertThat(finalPage.path("records").get(0).path("eventIdHex").asString())
          .isEqualTo(identities.get(128));
    }
  }

  private static KafkaObservationSession.RawEventPageRequest pageRequest(
      int partition, long start, long end, int maxRecords) {
    return new KafkaObservationSession.RawEventPageRequest(partition, start, end, maxRecords);
  }

  private JsonNode page(
      HttpClient client, URI uri, KafkaObservationSession.RawEventPageRequest pageRequest)
      throws Exception {
    final var response = request(client, uri, pageRequest);
    assertThat(response.statusCode()).isEqualTo(200);
    return json.readTree(response.body());
  }

  private int status(
      HttpClient client, URI uri, KafkaObservationSession.RawEventPageRequest pageRequest)
      throws Exception {
    return request(client, uri, pageRequest).statusCode();
  }

  private HttpResponse<String> request(
      HttpClient client, URI uri, KafkaObservationSession.RawEventPageRequest pageRequest)
      throws Exception {
    final String body = json.writeValueAsString(pageRequest);
    return client.send(HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(15))
        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
        HttpResponse.BodyHandlers.ofString());
  }

  private static void send(KafkaProducer<byte[], byte[]> producer, int partition,
      byte[] key, byte[] value) throws Exception {
    producer.send(new ProducerRecord<>("matching.events", partition, key, value))
        .get(15, TimeUnit.SECONDS);
  }

  private static MatchingEvent event(int partition, String commandId) {
    final byte[] identity = MatchingEventKey.encode(UUID.fromString(commandId), 0);
    return MatchingEvent.newBuilder().setSchemaVersion(1)
        .setEventId(ByteString.copyFrom(identity))
        .setTradingSessionId(SESSION).setPartitionId(partition)
        .setSourceCommandId(commandId).setSourceInputOffset(10).setOutputIndex(0)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay("2026-08-17").setContentSha256("a".repeat(64)))
        .setRoutingAlgorithmVersion("stable-least-loaded-v1")
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId("0198a111-0000-7000-8000-000000000011")
            .setAccountId("0198a111-0000-7000-8000-0000000000aa")
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setSide(Side.SIDE_BUY).setLeavesQuantityShares(100)
            .setRestingPriceUnits(100_000))
        .build();
  }
}
