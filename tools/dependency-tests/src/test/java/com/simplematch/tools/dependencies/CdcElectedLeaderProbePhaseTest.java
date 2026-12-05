package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CdcElectedLeaderProbePhaseTest {
  private final ObjectMapper mapper = new ObjectMapper();

  @TempDir Path directory;

  @Test
  void probeBootstrapRequiresExactlyTwoSurvivingInSyncReplicas() {
    final var stopped = new Node(2, "localhost", 19092);
    final var first = new Node(1, "localhost", 19091);
    final var third = new Node(3, "localhost", 19093);
    final var replicas = List.of(stopped, first, third);
    assertTrue(CdcElectedLeaderProbePhase.ready(
        new TopicPartitionInfo(0, third, replicas, List.of(first, third)), 2));
    assertFalse(CdcElectedLeaderProbePhase.ready(
        new TopicPartitionInfo(0, third, replicas, List.of(stopped, third)), 2));
    assertFalse(CdcElectedLeaderProbePhase.ready(
        new TopicPartitionInfo(0, third, replicas, List.of(first)), 2));
    assertFalse(CdcElectedLeaderProbePhase.ready(
        new TopicPartitionInfo(0, stopped, replicas, List.of(first, third)), 2));
    assertFalse(CdcElectedLeaderProbePhase.ready(
        new TopicPartitionInfo(1, third, replicas, List.of(first, third)), 2));
  }

  @Test
  void probeAttemptIsDurableBeforeAckAndFailureRetainsOriginalException() throws Exception {
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer());
    final var failure = new TimeoutException("Injected Kafka delivery failure");
    final var evidence = evidence();
    final var facts = mapper.createObjectNode()
        .put("all_intents_delivered", true)
        .put("physical_publications_observed", 6);
    facts.set("leader_while_old_broker_stopped",
        mapper.createObjectNode().put("partition", 12).put("leader", 2));

    try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
      final var pending =
          threads.submit(() ->
              new CdcElectedLeaderProbePhase()
                  .observe(
                      producer,
                      evidence,
                      facts,
                      () -> {
                        throw new IllegalStateException("Metadata unavailable");
                      }));
      final long until = System.nanoTime() + Duration.ofSeconds(3).toNanos();
      while (producer.history().isEmpty() && System.nanoTime() < until) {
        Thread.sleep(10);
      }
      assertEquals(1, producer.history().size(), "The actual recovery probe was not sent");
      final var sent = producer.history().getFirst();
      assertEquals("cdc-recovery-probe", sent.topic());
      assertEquals(0, sent.partition());
      assertArrayEquals("XTAI:2330".getBytes(StandardCharsets.UTF_8), sent.key());
      assertArrayEquals("leader-elected".getBytes(StandardCharsets.UTF_8), sent.value());

      try {
        final var beforeAck = mapper.readTree(directory.resolve("progress.json").toFile());
        final var attempt = beforeAck.path("recovery_phases").path("broker_leader_down_probe");
        assertTrue(attempt.path("all_intents_delivered").asBoolean());
        assertEquals("ATTEMPTING", attempt.path("probe_state").asText());
        assertEquals("UNKNOWN", attempt.path("probe_ack_outcome").asText());
      } finally {
        producer.errorNext(failure);
      }

      final var thrown = Assertions.assertThrows(
          ExecutionException.class, () -> pending.get(4, TimeUnit.SECONDS));
      assertSame(failure, thrown.getCause());
      assertEquals(1, failure.getSuppressed().length);
    }

    final var persisted = mapper.readTree(directory.resolve("progress.json").toFile())
        .path("recovery_phases").path("broker_leader_down_probe");
    assertEquals("FAILED", persisted.path("probe_state").asText());
    assertEquals("UNKNOWN", persisted.path("probe_ack_outcome").asText());
    assertEquals(TimeoutException.class.getName(), persisted.path("probe_exception_type").asText());
    assertEquals("KAFKA_DELIVERY_TIMEOUT", persisted.path("probe_failure_origin").asText());
    assertEquals("UNAVAILABLE", persisted.path("probe_partition_metadata_status").asText());
    assertTrue(persisted.path("probe_elapsed_nanos").asLong() >= 0);
  }

  @Test
  void successfulAckIsPersistedAndDoesNotAddAnotherProbe() throws Exception {
    final var producer = new MockProducer<byte[], byte[]>(
        true, null, new ByteArraySerializer(), new ByteArraySerializer());
    final long offset =
        new CdcElectedLeaderProbePhase()
            .observe(
                producer,
                evidence(),
                mapper.createObjectNode().put("all_intents_delivered", true),
                () -> {
                  throw new AssertionError("Success must not require failure diagnostics");
                });

    assertEquals(0L, offset);
    assertEquals(1, producer.history().size());
    final var recorded = phase();
    assertEquals("ACKED", recorded.path("probe_state").asText());
    assertEquals("ACKED", recorded.path("probe_ack_outcome").asText());
    assertTrue(recorded.path("probe_producer_ack_offset").isIntegralNumber());
    assertEquals(0L, recorded.path("probe_producer_ack_offset").asLong());
    assertEquals("cdc-recovery-probe", recorded.path("probe_topic").asText());
    assertTrue(recorded.path("probe_partition").isIntegralNumber());
    assertEquals(0, recorded.path("probe_partition").asInt());
  }

  @Test
  void synchronousSendTimeoutIsNotClassifiedAsDeliveryTimeout() throws Exception {
    final var timeout = new TimeoutException("Injected synchronous send timeout");
    final var sends = new AtomicInteger();
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        sends.incrementAndGet();
        throw timeout;
      }
    };
    assertSame(
        timeout,
        assertThrows(
            TimeoutException.class,
            () ->
                new CdcElectedLeaderProbePhase()
                    .observe(
                        producer,
                        evidence(),
                        mapper.createObjectNode(),
                        () -> {
                          throw new IllegalStateException("No metadata");
                        })));
    assertEquals(1, sends.get());
    final var recorded = phase();
    assertEquals("PRODUCER_SEND", recorded.path("probe_failure_origin").asText());
    assertEquals("FAILED", recorded.path("probe_state").asText());
    assertEquals("UNKNOWN", recorded.path("probe_ack_outcome").asText());
  }

  @Test
  void jdkFutureWaitTimeoutIsNotMisclassifiedAsKafkaDeliveryFailure() throws Exception {
    final var timeout = new java.util.concurrent.TimeoutException("Injected Future.get timeout");
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        final var queued = super.send(record);
        assertTrue(!queued.isDone(), "The wait-timeout fixture must not complete the send");
        return new CompletableFuture<>() {
          @Override
          public RecordMetadata get(long wait, TimeUnit unit)
              throws java.util.concurrent.TimeoutException {
            throw timeout;
          }
        };
      }
    };
    final var node = new Node(2, "localhost", 9092);
    final var metadata = new TopicPartitionInfo(0, node, List.of(node), List.of(node));

    final var thrown = assertThrows(java.util.concurrent.TimeoutException.class,
        () -> new CdcElectedLeaderProbePhase().observe(producer, evidence(),
            mapper.createObjectNode().put("all_intents_delivered", true), () -> metadata));
    assertSame(timeout, thrown);
    assertEquals(1, producer.history().size());
    final var recorded = phase();
    assertEquals("FUTURE_WAIT_TIMEOUT", recorded.path("probe_failure_origin").asText());
    assertEquals("UNKNOWN", recorded.path("probe_ack_outcome").asText());
    assertEquals(2, recorded.path("probe_partition_metadata").path("leader").asInt());
    assertEquals(0, recorded.path("probe_partition_metadata").path("partition").asInt());
  }

  @Test
  void interruptedFutureWaitRetainsFailureAndUnknownAck() throws Exception {
    final var interruption =
        new AtomicReference<InterruptedException>();
    final var producer =
        new MockProducer<byte[], byte[]>(
            false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
          @Override
          public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
            final var queued = super.send(record);
            assertTrue(!queued.isDone());
            return new CompletableFuture<>() {
              @Override
              public RecordMetadata get(long wait, TimeUnit unit)
                  throws InterruptedException,
                      ExecutionException,
                      java.util.concurrent.TimeoutException {
                assertEquals(8, wait);
                assertEquals(TimeUnit.SECONDS, unit);
                Thread.currentThread().interrupt();
                try {
                  return super.get(wait, unit);
                } catch (InterruptedException failure) {
                  interruption.set(failure);
                  throw failure;
                }
              }
            };
          }
        };
    final var node = new Node(2, "localhost", 9092);
    final var metadata = new TopicPartitionInfo(0, node, List.of(node), List.of(node));
    try {
      final var failure = assertThrows(InterruptedException.class,
          () -> new CdcElectedLeaderProbePhase().observe(producer, evidence(),
              mapper.createObjectNode(), () -> metadata));
      assertSame(interruption.get(), failure);
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertEquals(1, producer.history().size());
    final var recorded = phase();
    assertEquals("FUTURE_WAIT_INTERRUPTED", recorded.path("probe_failure_origin").asText());
    assertEquals("FAILED", recorded.path("probe_state").asText());
    assertEquals("UNKNOWN", recorded.path("probe_ack_outcome").asText());
  }

  @Test
  void nonTimeoutCompletionFailureRetainsExecutionException() throws Exception {
    final var cause = new IllegalStateException("Injected delivery failure");
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        final var pending = super.send(record);
        errorNext(cause);
        return pending;
      }
    };
    final var node = new Node(2, "localhost", 9092);
    final var metadata = new TopicPartitionInfo(0, node, List.of(node), List.of(node));
    final var thrown = assertThrows(ExecutionException.class,
        () -> new CdcElectedLeaderProbePhase().observe(producer, evidence(),
            mapper.createObjectNode(), () -> metadata));
    assertSame(cause, thrown.getCause());
    assertEquals(1, producer.history().size());
    assertEquals("FUTURE_COMPLETION_EXCEPTION", phase().path("probe_failure_origin").asText());
    assertEquals("FAILED", phase().path("probe_state").asText());
    assertEquals("UNKNOWN", phase().path("probe_ack_outcome").asText());
  }

  @Test
  void interruptedMetadataDiagnosticRetainsPrimaryFailureAndInterrupt() throws Exception {
    final var timeout = new TimeoutException("Injected Kafka delivery failure");
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        final var pending = super.send(record);
        errorNext(timeout);
        return pending;
      }
    };
    try {
      assertSame(timeout, assertThrows(TimeoutException.class,
          () -> new CdcElectedLeaderProbePhase().observe(producer, evidence(),
              mapper.createObjectNode(), () -> {
                Thread.currentThread().interrupt();
                new CompletableFuture<TopicPartitionInfo>().get();
                throw new AssertionError("Interrupted metadata wait completed");
              })));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertTrue(Arrays.stream(timeout.getSuppressed())
        .anyMatch(InterruptedException.class::isInstance));
    assertEquals("FAILED", phase().path("probe_state").asText());
    assertEquals("UNKNOWN", phase().path("probe_ack_outcome").asText());
  }

  @Test
  void diagnosticPersistenceFailureIsSuppressedWithoutReplacingProducerTimeout()
      throws Exception {
    final var timeout = new TimeoutException("Injected Kafka failure");
    final var progress = directory.resolve("progress.json");
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        try {
          assertEquals("ATTEMPTING", mapper.readTree(progress.toFile())
              .path("recovery_phases").path("broker_leader_down_probe")
              .path("probe_state").asText());
          Files.delete(progress);
          Files.createDirectory(progress);
        } catch (IOException brokenStorage) {
          throw new UncheckedIOException(brokenStorage);
        }
        final var pending = super.send(record);
        errorNext(timeout);
        return pending;
      }
    };

    final var thrown =
        assertThrows(
            TimeoutException.class,
            () ->
                new CdcElectedLeaderProbePhase()
                    .observe(
                        producer,
                        evidence(),
                        mapper.createObjectNode().put("all_intents_delivered", true),
                        () -> {
                          throw new IllegalStateException("Metadata unavailable");
                        }));
    assertSame(timeout, thrown);
    assertTrue(List.of(thrown.getSuppressed()).stream()
        .anyMatch(error -> error instanceof IOException));
    assertEquals(1, producer.history().size());
  }

  @Test
  void diagnosticAssertionErrorDoesNotMaskKafkaDeliveryTimeout() throws Exception {
    final var timeout = new TimeoutException("Injected Kafka delivery error");
    final var metadataFailure = new AssertionError("Metadata observer invariant failed");
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        final var pending = super.send(record);
        errorNext(timeout);
        return pending;
      }
    };
    final var thrown =
        assertThrows(
            TimeoutException.class,
            () ->
                new CdcElectedLeaderProbePhase()
                    .observe(
                        producer,
                        evidence(),
                        mapper.createObjectNode().put("all_intents_delivered", true),
                        () -> {
                          throw metadataFailure;
                        }));

    assertSame(timeout, thrown);
    assertTrue(List.of(thrown.getSuppressed()).contains(metadataFailure));
    assertEquals(1, producer.history().size());
    assertEquals("FAILED", phase().path("probe_state").asText());
    assertEquals("UNKNOWN", phase().path("probe_ack_outcome").asText());
  }

  @Test
  void metricObserverAssertionErrorDoesNotMaskKafkaDeliveryTimeout() throws Exception {
    final var timeout = new TimeoutException("Injected Kafka delivery error");
    final var metricsFailure = new AssertionError("Producer metric observer failed");
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        final var pending = super.send(record);
        errorNext(timeout);
        return pending;
      }

      @Override
      public Map<MetricName, Metric> metrics() {
        throw metricsFailure;
      }
    };
    final var node = new Node(2, "localhost", 9092);
    final var metadata = new TopicPartitionInfo(0, node, List.of(node), List.of(node));
    final var thrown = assertThrows(TimeoutException.class,
        () -> new CdcElectedLeaderProbePhase().observe(producer, evidence(),
            mapper.createObjectNode(), () -> metadata));

    assertSame(timeout, thrown);
    assertTrue(List.of(thrown.getSuppressed()).contains(metricsFailure));
    assertEquals(1, producer.history().size());
    assertEquals("FAILED", phase().path("probe_state").asText());
    assertEquals("UNAVAILABLE", phase().path("probe_producer_metrics_status").asText());
  }

  @Test
  void diagnosticMetricsDoNotConflateUnrelatedKafkaMetricGroups() throws Exception {
    final var timeout = new TimeoutException("Injected Kafka delivery error");
    final var retry = new MetricName("record-retry-total", "producer-metrics",
        "Retries", Map.of("client-id", "fixture"));
    final var unrelated = new MetricName("record-retry-total", "producer-node-metrics",
        "Unrelated node metric", Map.of("node-id", "1"));
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        final var pending = super.send(record);
        errorNext(timeout);
        return pending;
      }

      @Override
      public Map<MetricName, Metric> metrics() {
        final Map<MetricName, Metric> observed = new LinkedHashMap<>();
        observed.put(retry, metric(retry, 11));
        observed.put(unrelated, metric(unrelated, 99));
        return observed;
      }
    };
    final var node = new Node(2, "localhost", 9092);
    final var metadata = new TopicPartitionInfo(0, node, List.of(node), List.of(node));
    assertSame(timeout, assertThrows(TimeoutException.class,
        () -> new CdcElectedLeaderProbePhase().observe(producer, evidence(),
            mapper.createObjectNode(), () -> metadata)));

    final var captured = phase().path("probe_producer_metrics");
    assertTrue(captured.path("record-retry-total").isNumber());
    assertEquals(11.0, captured.path("record-retry-total").asDouble());
  }

  @Test
  void diagnosticRepeatingPrimaryTimeoutDoesNotCauseSelfSuppression() throws Exception {
    final var timeout = new TimeoutException("Primary producer timeout");
    final var producer = new MockProducer<byte[], byte[]>(
        false, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized Future<RecordMetadata> send(ProducerRecord<byte[], byte[]> record) {
        final var pending = super.send(record);
        errorNext(timeout);
        return pending;
      }
    };
    final var thrown =
        assertThrows(
            TimeoutException.class,
            () ->
                new CdcElectedLeaderProbePhase()
                    .observe(
                        producer,
                        evidence(),
                        mapper.createObjectNode(),
                        () -> {
                          throw timeout;
                        }));
    assertSame(timeout, thrown);
    assertEquals(1, producer.history().size());
    assertEquals("FAILED", phase().path("probe_state").asText());
    assertEquals("UNKNOWN", phase().path("probe_ack_outcome").asText());
  }

  @Test
  void unavailablePreSendEvidencePreventsUnauditedProbe() throws Exception {
    final var blockedDirectory = directory.resolve("not-a-directory");
    Files.writeString(blockedDirectory, "occupied");
    final var producer = new MockProducer<byte[], byte[]>(
        true, null, new ByteArraySerializer(), new ByteArraySerializer());
    final var evidence = new CdcRunEvidence(blockedDirectory,
        mapper.createObjectNode().put("run_id", "invalid-storage"), "fixture-network");

    assertThrows(
        IOException.class,
        () ->
            new CdcElectedLeaderProbePhase()
                .observe(
                    producer,
                    evidence,
                    mapper.createObjectNode(),
                    () -> {
                      throw new AssertionError("No metadata before send");
                    }));
    assertTrue(producer.history().isEmpty(), "Probe sent without a durable attempt");
  }

  private JsonNode phase() throws IOException {
    return mapper.readTree(directory.resolve("progress.json").toFile())
        .path("recovery_phases").path("broker_leader_down_probe");
  }

  private Metric metric(MetricName name, double value) {
    return new Metric() {
      @Override
      public MetricName metricName() {
        return name;
      }

      @Override
      public Object metricValue() {
        return value;
      }
    };
  }

  private CdcRunEvidence evidence() {
    return new CdcRunEvidence(directory, mapper.createObjectNode()
        .put("run_id", "controlled-recovery")
        .put("source_revision", "fixture-source")
        .put("source_input_sha256", "fixture-input"), "fixture-network");
  }
}
