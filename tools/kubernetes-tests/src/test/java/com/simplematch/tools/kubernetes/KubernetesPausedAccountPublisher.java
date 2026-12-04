package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.account.v2.AccountLifecycleState;
import com.simplematch.contracts.common.v2.EventMetadata;
import com.simplematch.contracts.common.v2.TwdNotional;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Publishes two selected synthetic Account events using the Query image's actual Kafka client. This
 * compiled test helper is mounted only into one run-owned fixture Job.
 */
public final class KubernetesPausedAccountPublisher {
  private KubernetesPausedAccountPublisher() {}

  /**
   * Delivers exact synthetic Kafka events, returning success only after broker acknowledgments.
   *
   * @param arguments one exact input path provisioned by the owning Kubernetes verifier
   * @throws Exception if the fixture, Kafka client, or broker acknowledgment is invalid
   */
  public static void main(String[] arguments) throws Exception {
    if (arguments.length != 1 || !Files.isRegularFile(Path.of(arguments[0]))) {
      throw new IllegalArgumentException("one readable paused-Account fixture is required");
    }
    final var mapper = new ObjectMapper();
    final var seeds = seeds(mapper.readTree(Path.of(arguments[0]).toFile()));
    final Map<String, Object> options =
        Map.of(
            "bootstrap.servers",
            "kafka:9092",
            "key.serializer",
            "org.apache.kafka.common.serialization.StringSerializer",
            "value.serializer",
            "org.apache.kafka.common.serialization.ByteArraySerializer",
            "acks",
            "all",
            "enable.idempotence",
            true,
            "request.timeout.ms",
            10000,
            "delivery.timeout.ms",
            30000);
    // Kafka clients are owned by the selected Query Boot image; test compilation adds no
    // separate client library or alternate runtime image to the Kubernetes test module.
    final Class<?> producerClass = Class.forName("org.apache.kafka.clients.producer.KafkaProducer");
    final Class<?> recordClass = Class.forName("org.apache.kafka.clients.producer.ProducerRecord");
    final var recordConstructor =
        recordClass.getConstructor(String.class, Integer.class, Object.class, Object.class);
    final var send = producerClass.getMethod("send", recordClass);
    try (var producer =
        (AutoCloseable) producerClass.getConstructor(Map.class).newInstance(options)) {
      for (var seed : seeds) {
        final byte[] payload = payload(seed);
        final Object record =
            recordConstructor.newInstance(
                "account.lifecycle", Integer.valueOf(seed.partition()), seed.accountId(), payload);
        final Object metadata =
            ((Future<?>) send.invoke(producer, record)).get(35, TimeUnit.SECONDS);
        final int partition = (int) metadata.getClass().getMethod("partition").invoke(metadata);
        final long offset = (long) metadata.getClass().getMethod("offset").invoke(metadata);
        if (partition != seed.partition() || offset < 0) {
          throw new IllegalStateException("Kafka did not acknowledge the selected Account input");
        }
      }
    }
  }

  static List<Seed> seeds(JsonNode input) {
    final Seed[] rows = new ObjectMapper().convertValue(input.required("seeds"), Seed[].class);
    if (rows.length != 2) {
      throw new IllegalArgumentException("two paused Account events are required");
    }
    final var accounts = new HashSet<String>();
    final var events = new HashSet<String>();
    for (int partition = 0; partition < rows.length; partition++) {
      final Seed row = rows[partition];
      if (!accounts.add(row.accountId())
          || !events.add(row.eventId())
          || row.partition() != partition) {
        throw new IllegalArgumentException("paused Account fixture contains ambiguous identities");
      }
    }
    return List.of(rows);
  }

  private static String canonicalUuid(String raw) {
    if (!UUID.fromString(raw).toString().equals(raw)) {
      throw new IllegalArgumentException("paused Account identity must be canonical");
    }
    return raw;
  }

  static byte[] payload(Seed seed) {
    return AccountLifecycleEvent.newBuilder()
        .setMetadata(
            EventMetadata.newBuilder()
                .setSchemaVersion("v2")
                .setEventId(seed.eventId())
                .setCreatedAtUnixMs(seed.createdAtUnixMs())
                .setSourceService("account-service"))
        .setAccountId(seed.accountId())
        .setOrderId(derivedIdentity(seed.eventId(), "order"))
        .setReservationId(derivedIdentity(seed.eventId(), "reservation"))
        .setState(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED)
        .setReservedNotional(TwdNotional.newBuilder().setUnits(seed.reservedNotionalUnits()))
        .build()
        .toByteArray();
  }

  private static String derivedIdentity(String eventId, String suffix) {
    return UUID.nameUUIDFromBytes((eventId + ":" + suffix).getBytes(StandardCharsets.UTF_8))
        .toString();
  }

  record Seed(
      String accountId,
      String eventId,
      int partition,
      long reservedNotionalUnits,
      long createdAtUnixMs) {
    Seed {
      canonicalUuid(accountId);
      canonicalUuid(eventId);
      if (partition < 0 || reservedNotionalUnits <= 0 || createdAtUnixMs <= 0) {
        throw new IllegalArgumentException("invalid paused Account event input");
      }
    }
  }
}
