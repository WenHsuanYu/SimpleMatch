package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

/** Exercises physical Kafka bytes and the real observer HTTP endpoint in a five-partition lab. */
@EmbeddedKafka(partitions = 5, topics = {"matching.commands", "matching.events"},
    brokerProperties = {"transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1"})
class KafkaRawEventPageTest {
  private static final String SESSION = "2026-08-17-regular";
  private final ObjectMapper json = new ObjectMapper();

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

    final var session = new AdminKafkaObservationSession(broker.getBrokersAsString(),
        "matching.commands", "matching.events", 5000, MatchingTopologyProfile.LOCAL_5_400);
    try (var server = new KafkaObservationHttpServer(session, 0)) {
      server.start();
      final var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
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

      final JsonNode firstPage = page(client, endpoint, 4, 0, 2, 1);
      assertThat(firstPage.path("topic").asText()).isEqualTo("matching.events");
      assertThat(firstPage.path("nextOffset").asLong()).isEqualTo(1L);
      final JsonNode initial = firstPage.path("records").get(0);
      assertThat(firstPage.path("records").size()).isEqualTo(1);
      assertThat(initial.path("partition").asInt()).isEqualTo(4);
      assertThat(initial.path("offset").asLong()).isZero();
      assertThat(initial.path("recordKeyHex").asText())
          .isEqualTo(HexFormat.of().formatHex(first.getEventId().toByteArray()));
      assertThat(initial.path("eventIdHex").asText())
          .isEqualTo(initial.path("recordKeyHex").asText());
      assertThat(initial.path("payloadSha256").asText())
          .isEqualTo(HexFormat.of().formatHex(
              FinalMatchingEventEnvelope.sha256(first.toByteArray())));
      assertThat(initial.path("sourceInputOffset").asLong()).isEqualTo(10L);

      final JsonNode repeated = page(client, endpoint, 4, 1, 2, 1);
      assertThat(repeated.path("nextOffset").asLong()).isEqualTo(2L);
      assertThat(repeated.path("records").get(0).path("eventIdHex").asText())
          .isEqualTo(initial.path("eventIdHex").asText());
      assertThat(repeated.path("records").get(0).path("offset").asLong()).isEqualTo(1L);

      assertThat(page(client, endpoint, 1, 0, 0, 128).path("records").size()).isZero();
      assertThat(page(client, endpoint, 0, 0, 1, 128).path("nextOffset").asLong())
          .isEqualTo(1L);
      for (int partition : new int[] {2, 3}) {
        assertThat(status(client, endpoint, partition, 0, 1, 1)).isEqualTo(503);
      }
      assertThat(status(client, endpoint, 1, 0, 1, 1)).isEqualTo(503);
      verifyTransactionalPages(broker, session, client, endpoint);
      try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
          broker.getBrokersAsString()))) {
        admin.deleteRecords(Map.of(new TopicPartition("matching.events", 4),
            RecordsToDelete.beforeOffset(1L))).all().get(15, TimeUnit.SECONDS);
      }
      assertThat(status(client, endpoint, 4, 0, 2, 1)).isEqualTo(503);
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
      assertThat(status(client, endpoint, 0, 0, 1, 1)).isEqualTo(503);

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
      assertThat(status(client, endpoint, 0, 0, 0, 1)).isEqualTo(503);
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
      final JsonNode abortedPage = page(client, endpoint, 1, 0, 2, 128);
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
      final JsonNode firstPage = page(client, endpoint, 1, 0, 6, 1);
      assertPageRecord(firstPage, first, 2L, 3L);
      final JsonNode secondPage = page(client, endpoint, 1, 3, 6, 1);
      assertPageRecord(secondPage, second, 4L, 5L);
      final JsonNode markerPage = page(client, endpoint, 1, 5, 6, 1);
      assertThat(markerPage.path("records").size()).isZero();
      assertThat(markerPage.path("nextOffset").asLong()).isEqualTo(6L);
      final JsonNode wholePage = page(client, endpoint, 1, 0, 6, 128);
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
    assertThat(page.path("records").get(0).path("eventIdHex").asText())
        .isEqualTo(HexFormat.of().formatHex(event.getEventId().toByteArray()));
    assertThat(page.path("nextOffset").asLong()).isEqualTo(nextOffset);
  }

  private JsonNode page(HttpClient client, URI uri, int partition, long start,
      long end, int maxRecords) throws Exception {
    final var response = request(client, uri, partition, start, end, maxRecords);
    assertThat(response.statusCode()).isEqualTo(200);
    return json.readTree(response.body());
  }

  private int status(HttpClient client, URI uri, int partition, long start,
      long end, int maxRecords) throws Exception {
    return request(client, uri, partition, start, end, maxRecords).statusCode();
  }

  private HttpResponse<String> request(HttpClient client, URI uri, int partition,
      long start, long end, int maxRecords) throws Exception {
    final String body = json.writeValueAsString(
        new KafkaObservationSession.RawEventPageRequest(partition, start, end, maxRecords));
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
    final byte[] identity = MatchingEventIdentityV1.eventId(
        SESSION, partition, UUID.fromString(commandId), 0);
    return MatchingEvent.newBuilder().setSchemaVersion(1).setIdentityVersion(1)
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
