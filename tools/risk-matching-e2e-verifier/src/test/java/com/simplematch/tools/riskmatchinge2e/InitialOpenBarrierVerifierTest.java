package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.InvalidProtocolBufferException;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.CloseBarrier;
import com.simplematch.contracts.matching.runtime.v1.CommandHeader;
import com.simplematch.contracts.matching.runtime.v1.MatchingCommand;
import com.simplematch.contracts.matching.runtime.v1.OpenBarrier;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

/** Independent physical offset-zero barrier proof and negative controls. */
@EmbeddedKafka(partitions = 5, topics = {"matching.commands", "matching.events"})
class InitialOpenBarrierVerifierTest {
  private static final String TOPIC = "matching.commands";
  private static final String DAY = "2026-08-17";
  private static final String SESSION = DAY + "-regular";
  private static final String ARTIFACT = "a".repeat(64);
  private static final String IMAGE = "sha256:" + "b".repeat(64);

  @Test
  void acceptsOnlyFiveMatchingOffsetZeroOpenBarriers() {
    final var proof = InitialOpenBarrierVerifier.verify(TOPIC, records());
    assertThat(proof.records()).hasSize(5);
    for (int partition = 0; partition < 5; partition++) {
      final var row = proof.records().get(partition);
      assertThat(row.partition()).isEqualTo(partition);
      assertThat(row.offset()).isZero();
      assertThat(row.commandId()).isEqualTo(row.recordKey());
      assertThat(row.tradingSessionId()).isEqualTo(SESSION);
      assertThat(row.tradingDay()).isEqualTo(DAY);
      assertThat(row.artifactContentSha256()).isEqualTo(ARTIFACT);
      assertThat(row.matchingImageDigest()).isEqualTo(IMAGE);
      assertThat(row.schemaVersion()).isEqualTo(1);
      assertThat(row.eventSchemaVersion()).isEqualTo(1);
      assertThat(row.eventIdentityVersion()).isEqualTo(1);
      assertThat(row.expectedPartitionCount()).isEqualTo(5);
      assertThat(row.payloadSha256()).matches("[0-9a-f]{64}");
    }
  }

  @Test
  void rejectsMissingDuplicateAndShiftedInitialPhysicalRecords() {
    final var input = records();
    fail(input.subList(0, 4));
    final var duplicated = new ArrayList<>(input);
    duplicated.set(4, input.get(3));
    fail(duplicated);
    final var shifted = new ArrayList<>(input);
    final var old = shifted.get(2);
    shifted.set(2, new ObservedRecord(2, 1, old.timestamp(), old.key(), old.value()));
    fail(shifted);
    fail(List.of());
    fail(List.of(input.getFirst()));
  }

  @Test
  void rejectsWrongKafkaKeyAndInvalidCommandIdentity() {
    final var wrongKey = new ArrayList<>(records());
    final var old = wrongKey.get(1);
    wrongKey.set(1, new ObservedRecord(1, 0, old.timestamp(), id(4), old.value()));
    fail(wrongKey);
    fail(change(1, command -> command.toBuilder()
        .setHeader(command.getHeader().toBuilder().setCommandId("not-a-uuid")).build()));
    final var sameAcrossPartitions = change(1, command -> command.toBuilder()
        .setHeader(command.getHeader().toBuilder().setCommandId(id(0))).build());
    fail(sameAcrossPartitions);
  }

  @Test
  void rejectsNonOpenPayloadAndMalformedProtobuf() {
    fail(change(3, command -> command.toBuilder().clearOpenBarrier()
        .setCloseBarrier(CloseBarrier.getDefaultInstance()).build()));
    final var malformed = new ArrayList<>(records());
    final var old = malformed.get(0);
    malformed.set(0, new ObservedRecord(0, 0, old.timestamp(), old.key(),
        new Bytes(new byte[] {(byte) 0xff, (byte) 0xff})));
    fail(malformed);
  }

  @Test
  void rejectsHeaderAndEventVersionMismatchAndWrongPartitionCount() {
    fail(change(1, command -> command.toBuilder().setHeader(
        command.getHeader().toBuilder().setSchemaVersion(2)).build()));
    fail(change(1, command -> command.toBuilder().setHeader(
        command.getHeader().toBuilder().setPartitionId(3)).build()));
    fail(change(1, command -> command.toBuilder().setOpenBarrier(
        command.getOpenBarrier().toBuilder().setEventSchemaVersion(2)).build()));
    fail(change(1, command -> command.toBuilder().setOpenBarrier(
        command.getOpenBarrier().toBuilder().setEventIdentityVersion(2)).build()));
    fail(change(1, command -> command.toBuilder().setOpenBarrier(
        command.getOpenBarrier().toBuilder().setExpectedPartitionCount(15)).build()));
  }

  @Test
  void rejectsCrossPartitionArtifactSessionRoutingAndImageDrift() {
    fail(change(2, command -> command.toBuilder().setHeader(
        command.getHeader().toBuilder().setTradingSessionId("2026-08-18-regular")).build()));
    fail(change(2, command -> command.toBuilder().setHeader(
        command.getHeader().toBuilder().setArtifactIdentity(
            command.getHeader().getArtifactIdentity().toBuilder().setContentSha256("c".repeat(64))))
        .build()));
    fail(change(2, command -> command.toBuilder().setHeader(
        command.getHeader().toBuilder().setArtifactIdentity(
            command.getHeader().getArtifactIdentity().toBuilder().setTradingDay("2026-08-18")))
        .build()));
    fail(change(2, command -> command.toBuilder().setHeader(
        command.getHeader().toBuilder().setRoutingAlgorithmVersion("unexpected-routing"))
        .build()));
    fail(change(2, command -> command.toBuilder().setOpenBarrier(
        command.getOpenBarrier().toBuilder().setMatchingImageDigest("sha256:" + "d".repeat(64)))
        .build()));
    fail(change(2, command -> command.toBuilder().setOpenBarrier(
        command.getOpenBarrier().toBuilder().setMatchingImageDigest("not-a-digest"))
        .build()));
  }

  @Test
  @Timeout(90)
  void realEmbeddedKafkaEndpointVerifiesAndRejectsTruncatedInitialHistory(
      EmbeddedKafkaBroker broker) throws Exception {
    try (var producer = new KafkaProducer<String, byte[]>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()))) {
      for (int partition = 0; partition < 5; partition++) {
        final MatchingCommand command = command(partition);
        producer.send(new ProducerRecord<>(TOPIC, partition,
            command.getHeader().getCommandId(), command.toByteArray()))
            .get(15, TimeUnit.SECONDS);
      }
    }
    final var session = new AdminKafkaObservationSession(broker.getBrokersAsString(),
        TOPIC, "matching.events", 5000, MatchingTopologyProfile.LOCAL_5_400);
    try (var server = new KafkaObservationHttpServer(session, 0)) {
      server.start();
      final URI endpoint = URI.create("http://127.0.0.1:" + server.port()
          + "/initial-open-barriers");
      final var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
      final var valid = request(client, endpoint, true);
      assertThat(valid.statusCode()).isEqualTo(200);
      final JsonNode body = new ObjectMapper().readTree(valid.body());
      assertThat(body.path("topic").asText()).isEqualTo(TOPIC);
      assertThat(body.path("records").size()).isEqualTo(5);
      assertThat(body.path("records").get(4).path("offset").asLong()).isZero();
      assertThat(body.path("records").get(4).path("payloadSha256").asText())
          .matches("[0-9a-f]{64}");
      assertThat(request(client, endpoint, false).statusCode()).isEqualTo(405);
      try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
          broker.getBrokersAsString()))) {
        admin.deleteRecords(Map.of(new TopicPartition(TOPIC, 4),
            RecordsToDelete.beforeOffset(1L))).all().get(15, TimeUnit.SECONDS);
      }
      assertThat(request(client, endpoint, true).statusCode()).isEqualTo(503);
    }
  }

  private static HttpResponse<String> request(HttpClient client, URI endpoint, boolean post)
      throws Exception {
    final var builder = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(15));
    return client.send(post ? builder.POST(HttpRequest.BodyPublishers.noBody()).build()
        : builder.GET().build(), HttpResponse.BodyHandlers.ofString());
  }

  private static void fail(List<ObservedRecord> input) {
    assertThatThrownBy(() -> InitialOpenBarrierVerifier.verify(TOPIC, input))
        .isInstanceOf(IllegalStateException.class);
  }

  private static List<ObservedRecord> change(int partition,
      UnaryOperator<MatchingCommand> transform) {
    final var result = new ArrayList<>(records());
    final var old = result.get(partition);
    final MatchingCommand command;
    try {
      command = MatchingCommand.parseFrom(old.value().toByteArray());
    } catch (InvalidProtocolBufferException impossible) {
      throw new IllegalStateException(impossible);
    }
    final var changed = transform.apply(command);
    result.set(partition, new ObservedRecord(partition, 0, old.timestamp(),
        changed.getHeader().getCommandId(), new Bytes(changed.toByteArray())));
    return result;
  }

  private static List<ObservedRecord> records() {
    return IntStream.range(0, 5).mapToObj(partition -> {
      final MatchingCommand command = command(partition);
      return new ObservedRecord(partition, 0L, 100L, command.getHeader().getCommandId(),
          new Bytes(command.toByteArray()));
    }).toList();
  }

  private static MatchingCommand command(int partition) {
    return MatchingCommand.newBuilder().setHeader(CommandHeader.newBuilder()
        .setSchemaVersion(1).setPartitionId(partition).setCommandId(id(partition))
        .setTradingSessionId(SESSION)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay(DAY).setContentSha256(ARTIFACT))
        .setRoutingAlgorithmVersion("stable-least-loaded-v1"))
        .setOpenBarrier(OpenBarrier.newBuilder().setExpectedPartitionCount(5)
            .setEventSchemaVersion(1).setEventIdentityVersion(1)
            .setMatchingImageDigest(IMAGE))
        .build();
  }

  private static String id(int partition) {
    return UUID.fromString("0198a111-0000-7000-8000-00000000000" + (partition + 1)).toString();
  }
}
