package com.simplematch.tools.dependencies;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TimeoutException;

/** Observes the recovery probe without changing the Kafka publication contract. */
final class CdcElectedLeaderProbePhase {
  static final String PROBE_TOPIC = "cdc-recovery-probe";
  static final String ACKS = "all";
  static final int MAX_BLOCK_MS = 3000;
  static final int REQUEST_TIMEOUT_MS = 2000;
  static final int DELIVERY_TIMEOUT_MS = 5000;
  static final int ACK_WAIT_SECONDS = 8;
  private static final String PHASE = "broker_leader_down_probe";
  private static final Set<String> METRICS = Set.of("record-retry-total",
      "record-error-total", "request-latency-avg", "requests-in-flight",
      "record-queue-time-avg", "record-send-rate", "record-retry-rate");
  private static final byte[] KEY = "XTAI:2330".getBytes(StandardCharsets.UTF_8);
  private final ObjectMapper mapper = new ObjectMapper();

  static boolean ready(TopicPartitionInfo partition, int stoppedBroker) {
    final var replicas = partition.replicas().stream().map(Node::id)
        .collect(Collectors.toSet());
    final var isr = partition.isr().stream().map(Node::id).collect(Collectors.toSet());
    return partition.partition() == 0 && partition.leader() != null
        && partition.replicas().size() == 3 && replicas.size() == 3
        && replicas.contains(stoppedBroker) && partition.isr().size() == 2
        && isr.size() == 2 && !isr.contains(stoppedBroker)
        && replicas.containsAll(isr) && isr.contains(partition.leader().id());
  }

  long observe(Producer<byte[], byte[]> producer, CdcRunEvidence evidence,
      ObjectNode observation, Callable<TopicPartitionInfo> probeMetadata) throws Exception {
    final long started = System.nanoTime();
    final var attempt = observation.deepCopy();
    attempt.put("probe_topic", PROBE_TOPIC).put("probe_partition", 0)
        .put("probe_acks", ACKS).put("probe_max_block_ms", MAX_BLOCK_MS)
        .put("probe_request_timeout_ms", REQUEST_TIMEOUT_MS)
        .put("probe_delivery_timeout_ms", DELIVERY_TIMEOUT_MS)
        .put("probe_ack_wait_seconds", ACK_WAIT_SECONDS)
        .put("probe_attempt", 1).put("probe_started_at", Instant.now().toString())
        .put("probe_state", "ATTEMPTING").put("probe_ack_outcome", "UNKNOWN");
    // Failure to persist the attempt must prevent the send, not create an unaudited probe.
    evidence.recoveryPhase(PHASE, attempt);

    final long offset;
    try {
      offset = sendProbe(producer, "leader-elected",
          origin -> attempt.put("probe_failure_origin", origin.name()));
    } catch (Exception | AssertionError failure) {
      attempt.put("probe_state", "FAILED")
          .put("probe_ack_outcome", "UNKNOWN")
          .put("probe_exception_type", failure.getClass().getName())
          .put("probe_finished_at", Instant.now().toString())
          .put("probe_elapsed_nanos", Math.max(0L, System.nanoTime() - started));
      // Restore interruption after the bounded diagnostic and evidence write.
      boolean interrupted = Thread.interrupted() || failure instanceof InterruptedException;
      try {
        interrupted |= recordDiagnostics(producer, probeMetadata, attempt, failure);
        try {
          evidence.recoveryPhase(PHASE, attempt);
        } catch (Exception | AssertionError persistenceFailure) {
          suppressDiagnosticFailure(failure, persistenceFailure);
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
      throw failure;
    }
    attempt.put("probe_state", "ACKED").put("probe_ack_outcome", "ACKED")
        .put("probe_producer_ack_offset", offset)
        .put("probe_finished_at", Instant.now().toString())
        .put("probe_elapsed_nanos", Math.max(0L, System.nanoTime() - started));
    evidence.recoveryPhase(PHASE, attempt);
    return offset;
  }

  static long sendProbe(Producer<byte[], byte[]> producer, String value) throws Exception {
    return sendProbe(producer, value, origin -> {});
  }

  private static long sendProbe(Producer<byte[], byte[]> producer, String value,
      Consumer<FailureOrigin> recordOrigin) throws Exception {
    final Future<RecordMetadata> pending;
    try {
      pending = producer.send(new ProducerRecord<>(PROBE_TOPIC, 0, KEY,
          value.getBytes(StandardCharsets.UTF_8)));
    } catch (RuntimeException | AssertionError failure) {
      recordOrigin.accept(FailureOrigin.PRODUCER_SEND);
      throw failure;
    }
    try {
      return pending.get(ACK_WAIT_SECONDS, TimeUnit.SECONDS).offset();
    } catch (ExecutionException failure) {
      if (failure.getCause() instanceof TimeoutException timeout) {
        recordOrigin.accept(FailureOrigin.KAFKA_DELIVERY_TIMEOUT);
        throw timeout;
      }
      recordOrigin.accept(FailureOrigin.FUTURE_COMPLETION_EXCEPTION);
      throw failure;
    } catch (java.util.concurrent.TimeoutException failure) {
      recordOrigin.accept(FailureOrigin.FUTURE_WAIT_TIMEOUT);
      throw failure;
    } catch (InterruptedException failure) {
      recordOrigin.accept(FailureOrigin.FUTURE_WAIT_INTERRUPTED);
      throw failure;
    } catch (RuntimeException | AssertionError failure) {
      recordOrigin.accept(FailureOrigin.FUTURE_WAIT_FAILURE);
      throw failure;
    }
  }

  private enum FailureOrigin {
    PRODUCER_SEND,
    KAFKA_DELIVERY_TIMEOUT,
    FUTURE_COMPLETION_EXCEPTION,
    FUTURE_WAIT_TIMEOUT,
    FUTURE_WAIT_INTERRUPTED,
    FUTURE_WAIT_FAILURE
  }

  private boolean recordDiagnostics(Producer<byte[], byte[]> producer,
      Callable<TopicPartitionInfo> probeMetadata, ObjectNode attempt, Throwable failure) {
    boolean interrupted = false;
    try {
      final TopicPartitionInfo partition = probeMetadata.call();
      if (partition == null || partition.partition() != 0) {
        throw new IllegalStateException("Probe partition metadata did not describe partition 0");
      }
      final var observed = mapper.createObjectNode().put("topic", PROBE_TOPIC)
          .put("partition", partition.partition())
          .put("observed_at", Instant.now().toString());
      if (partition.leader() == null) {
        observed.putNull("leader");
      } else {
        observed.put("leader", partition.leader().id());
      }
      observed.set("replicas", mapper.valueToTree(
          partition.replicas().stream().map(node -> node.id()).toList()));
      observed.set("isr", mapper.valueToTree(
          partition.isr().stream().map(node -> node.id()).toList()));
      attempt.set("probe_partition_metadata", observed);
    } catch (Exception | AssertionError unavailable) {
      interrupted = unavailable instanceof InterruptedException;
      attempt.put("probe_partition_metadata_status", "UNAVAILABLE");
      suppressDiagnosticFailure(failure, unavailable);
    }

    try {
      final var selected = mapper.createObjectNode();
      final Map<MetricName, ? extends Metric>
          observed = producer.metrics();
      for (String name : METRICS.stream().sorted().toList()) {
        final var matching = observed.entrySet().stream()
            .filter(entry -> name.equals(entry.getKey().name())
                && "producer-metrics".equals(entry.getKey().group()))
            .limit(2).toList();
        // Do not overwrite two differently tagged metrics under the same bare name.
        if (matching.size() == 1) {
          final Object value = matching.getFirst().getValue().metricValue();
          if (value instanceof Number number && Double.isFinite(number.doubleValue())) {
            selected.put(name, number.doubleValue());
          }
        }
      }
      attempt.set("probe_producer_metrics", selected);
      attempt.put("probe_producer_metrics_status",
          selected.isEmpty() ? "UNAVAILABLE" : "OBSERVED");
    } catch (RuntimeException | AssertionError unavailable) {
      attempt.put("probe_producer_metrics_status", "UNAVAILABLE");
      suppressDiagnosticFailure(failure, unavailable);
    }
    return interrupted;
  }

  private static void suppressDiagnosticFailure(Throwable original, Throwable diagnostic) {
    try {
      original.addSuppressed(diagnostic);
    } catch (IllegalArgumentException selfSuppression) {
      // Throwable.addSuppressed rejects only self-suppression; keep the original throwable.
    }
  }
}
