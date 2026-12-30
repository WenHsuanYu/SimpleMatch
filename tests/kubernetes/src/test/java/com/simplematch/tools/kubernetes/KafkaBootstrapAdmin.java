package com.simplematch.tools.kubernetes;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Executes native Kafka CLI administration commands inside the kafka-0 pod. */
public final class KafkaBootstrapAdmin {

  private static final String KAFKA_POD = "kafka-0";
  private static final String KAFKA_CONTAINER = "kafka";
  private static final String BOOTSTRAP = "kafka:9092";
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  private static final Pattern TOPIC_ID = Pattern.compile("TopicId:\\s*(\\S+)");
  private static final List<String> BUSINESS_TOPICS =
      List.of("matching.commands", "matching.events", "account.lifecycle");

  private final KubernetesScenarioContext context;

  /** Creates an admin adapter executing native Kafka CLI commands in the cluster's kafka-0 pod. */
  public KafkaBootstrapAdmin(KubernetesScenarioContext context) {
    this.context = Objects.requireNonNull(context, "context");
  }

  /** Returns the current Kafka TopicId for a business topic. */
  public String topicId(String topic, Duration budget) throws Exception {
    final String output =
        context.execInPod(
            KAFKA_POD,
            KAFKA_CONTAINER,
            budget,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            BOOTSTRAP,
            "--describe",
            "--topic",
            Objects.requireNonNull(topic, "topic"));
    final Matcher matcher = TOPIC_ID.matcher(output);
    if (!matcher.find()) {
      throw new IllegalStateException("TopicId not found in kafka-topics output for " + topic);
    }
    return matcher.group(1);
  }

  /**
   * Deletes and recreates only the three daily business topics with fresh topic IDs, then
   * initializes {@code matching-partition-consumer} explicitly to offset zero (#382, #422).
   */
  public void recreateBusinessTopicsAndInitMatching(Duration budget) throws Exception {
    final Instant deadline = Instant.now().plus(budget);
    for (String topic : BUSINESS_TOPICS) {
      context.execInPod(
          KAFKA_POD,
          KAFKA_CONTAINER,
          remaining(deadline),
          "/opt/kafka/bin/kafka-topics.sh",
          "--bootstrap-server",
          BOOTSTRAP,
          "--delete",
          "--if-exists",
          "--topic",
          topic);
    }
    awaitTopicsAbsent(deadline);
    for (String topic : BUSINESS_TOPICS) {
      context.execInPod(
          KAFKA_POD,
          KAFKA_CONTAINER,
          remaining(deadline),
          "/opt/kafka/bin/kafka-topics.sh",
          "--bootstrap-server",
          BOOTSTRAP,
          "--create",
          "--topic",
          topic,
          "--partitions",
          "5",
          "--replication-factor",
          "3",
          "--config",
          "cleanup.policy=delete",
          "--config",
          "min.insync.replicas=2",
          "--config",
          "unclean.leader.election.enable=false");
    }
    verifyEmptyTopic("matching.commands", 5, remaining(deadline));
    context.execInPod(
        KAFKA_POD,
        KAFKA_CONTAINER,
        remaining(deadline),
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        BOOTSTRAP,
        "--group",
        "matching-partition-consumer",
        "--topic",
        "matching.commands",
        "--reset-offsets",
        "--to-earliest",
        "--execute");
  }

  private void verifyEmptyTopic(String topic, int partitions, Duration budget) throws Exception {
    final String output =
        context.execInPod(
            KAFKA_POD,
            KAFKA_CONTAINER,
            budget,
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            BOOTSTRAP,
            "--topic",
            topic,
            "--time",
            "-1");
    int count = 0;
    for (String line : output.lines().map(String::trim).filter(l -> !l.isEmpty()).toList()) {
      final String[] parts = line.split(":", -1);
      if (parts.length == 3 && topic.equals(parts[0])) {
        final long end = Long.parseLong(parts[2]);
        if (end != 0L) {
          throw new IllegalStateException(
              "Refusing explicit-zero init: " + topic + "-" + parts[1] + " is not empty ("
                  + end + ")");
        }
        count++;
      }
    }
    if (count != partitions) {
      throw new IllegalStateException(
          "Expected " + partitions + " empty partitions on " + topic + ", saw " + count);
    }
  }

  private void awaitTopicsAbsent(Instant deadline) throws Exception {
    while (Instant.now().isBefore(deadline)) {
      final String listed =
          context.execInPod(
              KAFKA_POD,
              KAFKA_CONTAINER,
              remaining(deadline),
              "/opt/kafka/bin/kafka-topics.sh",
              "--bootstrap-server",
              BOOTSTRAP,
              "--list");
      final var existing = listed.lines().map(String::trim).collect(Collectors.toSet());
      if (BUSINESS_TOPICS.stream().noneMatch(existing::contains)) {
        return;
      }
      Thread.sleep(250);
    }
    throw new IllegalStateException("Timed out waiting for business topics to be deleted");
  }

  private static Duration remaining(Instant deadline) {
    final Duration left = Duration.between(Instant.now(), deadline);
    if (left.isNegative() || left.isZero()) {
      throw new IllegalStateException("Kafka topic rotation budget exhausted");
    }
    return left;
  }

  /** Returns the next committed offset for a consumer group and topic partition. */
  public long committedNextOffset(String groupId, String topic, int partition, Duration budget)
      throws Exception {
    final String output = context.execInPod(
        KAFKA_POD,
        KAFKA_CONTAINER,
        budget,
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        BOOTSTRAP,
        "--group",
        Objects.requireNonNull(groupId, "groupId"),
        "--describe",
        "--offsets");
    final String targetPartition = Integer.toString(partition);
    for (String line : output.lines().toList()) {
      final String[] cols = WHITESPACE.split(line.trim(), -1);
      if (cols.length >= 4
          && groupId.equals(cols[0])
          && topic.equals(cols[1])
          && targetPartition.equals(cols[2])) {
        if ("-".equals(cols[3])) {
          throw new IllegalStateException(
              "No committed offset for " + groupId + " on " + topic + "-" + partition);
        }
        return Long.parseLong(cols[3]);
      }
    }
    throw new IllegalStateException(
        "No committed offset entry for " + groupId + " on " + topic + "-" + partition);
  }
}
