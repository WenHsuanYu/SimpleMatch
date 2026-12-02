package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Reproduces Kafka broker transaction behavior that the Matching Lease handover
 * protocol must account for. These broker witnesses do not prove a safe native
 * Matching transaction implementation or Kubernetes Lease authority.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class KafkaTransactionalFencingL2Test {
  private KafkaContainer kafka;
  private String bootstrap;

  @BeforeAll
  void startBroker() {
    kafka =
        new KafkaContainer("apache/kafka:4.3.1")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx512m")
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .withLabel("simplematch.io/lifecycle", "disposable")
            .withLabel("simplematch.io/managed-by", "l2-transaction-fixture")
            .withStartupTimeout(Duration.ofMinutes(2));
    kafka.start();
    bootstrap = kafka.getBootstrapServers();
  }

  @AfterAll
  void stopBroker() {
    if (kafka != null) {
      kafka.stop();
    }
  }

  private String uniqueName(String prefix) {
    return prefix + "-" + UUID.randomUUID();
  }

  private void createTopics(String... topics) throws Exception {
    try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      final var definitions = new ArrayList<NewTopic>();
      for (String topic : topics) {
        definitions.add(new NewTopic(topic, 1, (short) 1));
      }
      admin.createTopics(definitions).all().get(20, TimeUnit.SECONDS);
    }
  }

  private Properties producerProperties(String transactionId) {
    final var properties = new Properties();
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    properties.put(ProducerConfig.ACKS_CONFIG, "all");
    properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "30000");
    properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
    properties.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "30000");
    if (transactionId != null) {
      properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionId);
    }
    return properties;
  }

  private KafkaProducer<String, String> producer(String transactionId) {
    return new KafkaProducer<>(producerProperties(transactionId));
  }

  private Properties consumerProperties(String group, String isolation) {
    final var properties = new Properties();
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, group);
    properties.put(
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolation);
    properties.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");
    properties.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "1000");
    return properties;
  }

  private KafkaConsumer<String, String> consumer(String group, String isolation) {
    return new KafkaConsumer<>(consumerProperties(group, isolation));
  }

  private void awaitAssigned(KafkaConsumer<String, String> consumer, TopicPartition partition) {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
    while (!consumer.assignment().contains(partition) && System.nanoTime() < deadline) {
      consumer.poll(Duration.ofMillis(150));
    }
    assertTrue(consumer.assignment().contains(partition), "expected current partition assignment");
  }

  private void seedCommands(String commands, int count) throws Exception {
    try (var input = producer(null)) {
      for (int i = 0; i < count; ++i) {
        input
            .send(new ProducerRecord<>(commands, 0, "command-" + i, "command-" + i))
            .get(15, TimeUnit.SECONDS);
      }
    }
  }

  private long append(KafkaProducer<String, String> producer, String topic, String event)
      throws Exception {
    return producer
        .send(new ProducerRecord<>(topic, 0, event, event))
        .get(15, TimeUnit.SECONDS)
        .offset();
  }

  private void stageOffset(
      KafkaProducer<String, String> producer,
      String commands,
      long nextOffset,
      ConsumerGroupMetadata metadata) {
    producer.sendOffsetsToTransaction(
        Map.of(new TopicPartition(commands, 0), new OffsetAndMetadata(nextOffset)), metadata);
  }

  private ConsumerGroupMetadata manualAssignmentGroup(String group, String commands) {
    // The current native runtime calls rd_kafka_assign, not subscribe.
    // Use real KafkaConsumer.assign() to obtain the corresponding metadata
    // rather than manufacturing an unknown-generation metadata instance.
    try (var manual = consumer(group, "read_committed")) {
      manual.assign(List.of(new TopicPartition(commands, 0)));
      final ConsumerGroupMetadata metadata = manual.groupMetadata();
      assertEquals(-1, metadata.generationId());
      return metadata;
    }
  }

  private long committedNext(String commands, String group) {
    final var partition = new TopicPartition(commands, 0);
    try (var inspector = consumer(group, "read_committed")) {
      inspector.assign(List.of(partition));
      final var committed = inspector.committed(Set.of(partition)).get(partition);
      return committed == null ? -1 : committed.offset();
    }
  }

  private List<String> values(String events, String isolation, int required) {
    final var partition = new TopicPartition(events, 0);
    final var result = new ArrayList<String>();
    try (var inspector = consumer(uniqueName("l2-observe"), isolation)) {
      inspector.assign(List.of(partition));
      inspector.seekToBeginning(List.of(partition));
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
      while (System.nanoTime() < deadline && result.size() < required) {
        for (var message : inspector.poll(Duration.ofMillis(200))) {
          result.add(message.value());
        }
      }
    }
    return result;
  }

  private static void requireBrokerFencing(
      KafkaProducer<String, String> stale, String events, boolean alreadyInTransaction) {
    try {
      if (!alreadyInTransaction) {
        stale.beginTransaction();
      }
      stale
          .send(new ProducerRecord<>(events, 0, "must-fence", "must-fence"))
          .get(15, TimeUnit.SECONDS);
      stale.commitTransaction();
      fail("the stale producer successfully committed after epoch fencing");
    } catch (Exception error) {
      boolean fenced = false;
      for (Throwable cause = error; cause != null; cause = cause.getCause()) {
        fenced |= cause instanceof InvalidProducerEpochException
            || cause instanceof ProducerFencedException;
      }
      assertTrue(fenced, "expected an epoch/fenced error, got " + error);
    }
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void delayedOldInitializationCanReverseFenceNewOwnerAndRegressIdOnlyOffset()
      throws Exception {
    final String commands = uniqueName("l2-commands");
    final String events = uniqueName("l2-events");
    final String group = uniqueName("l2-group");
    final String identity = uniqueName("l2-fixed-txid");
    createTopics(commands, events);
    seedCommands(commands, 10);
    final ConsumerGroupMetadata manualMetadata = manualAssignmentGroup(group, commands);

    try (var a = producer(identity);
        var delayedOld = producer(identity);
        var b = producer(identity)) {
      // delayedOld's handle is constructed before B, but FIRST initialized later.
      a.initTransactions();
      a.beginTransaction();
      append(a, events, "A-first");
      stageOffset(a, commands, 2, manualMetadata);
      a.commitTransaction();
      assertEquals(2, committedNext(commands, group));

      b.initTransactions();
      requireBrokerFencing(a, events, false);
      b.beginTransaction();
      append(b, events, "B-next");
      stageOffset(b, commands, 4, manualMetadata);
      b.commitTransaction();
      assertEquals(4, committedNext(commands, group));

      delayedOld.initTransactions();
      requireBrokerFencing(b, events, false);
      delayedOld.beginTransaction();
      append(delayedOld, events, "A-stale-after-B");
      stageOffset(delayedOld, commands, 2, manualMetadata);
      delayedOld.commitTransaction();
      assertEquals(2, committedNext(commands, group));
      assertEquals(
          List.of("A-first", "B-next", "A-stale-after-B"),
          values(events, "read_committed", 3));
    }
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void abortedAndZeroOrMultipleOutputTransactionsHaveAtomicVisibility()
      throws Exception {
    final String commands = uniqueName("l2-commands");
    final String events = uniqueName("l2-events");
    final String group = uniqueName("l2-group");
    final String identity = uniqueName("l2-fixed-txid");
    createTopics(commands, events);
    seedCommands(commands, 10);
    final ConsumerGroupMetadata manualMetadata = manualAssignmentGroup(group, commands);

    try (var a = producer(identity); var b = producer(identity)) {
      a.initTransactions();
      a.beginTransaction();
      append(a, events, "old-aborted");
      stageOffset(a, commands, 1, manualMetadata);
      b.initTransactions();
      requireBrokerFencing(a, events, true);
      b.beginTransaction();
      append(b, events, "new-committed");
      stageOffset(b, commands, 2, manualMetadata);
      b.commitTransaction();
      assertEquals(2, committedNext(commands, group));

      b.beginTransaction();
      stageOffset(b, commands, 3, manualMetadata);
      b.commitTransaction();
      assertEquals(3, committedNext(commands, group));

      b.beginTransaction();
      append(b, events, "batch-aborted-1");
      append(b, events, "batch-aborted-2");
      stageOffset(b, commands, 9, manualMetadata);
      b.abortTransaction();
      assertEquals(3, committedNext(commands, group));

      b.beginTransaction();
      append(b, events, "batch-committed-1");
      append(b, events, "batch-committed-2");
      stageOffset(b, commands, 4, manualMetadata);
      b.commitTransaction();
      assertEquals(4, committedNext(commands, group));
    }
    assertEquals(
        List.of("new-committed", "batch-committed-1", "batch-committed-2"),
        values(events, "read_committed", 3));
    final List<String> physical = values(events, "read_uncommitted", 6);
    assertTrue(physical.contains("old-aborted"));
    assertTrue(physical.contains("batch-aborted-1"));
    assertTrue(physical.contains("batch-aborted-2"));
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void realGroupGenerationRejectsStaleMemberButNotUnassignedCurrentMember()
      throws Exception {
    final String commands = uniqueName("l2-commands");
    final String events = uniqueName("l2-events");
    final String group = uniqueName("l2-group");
    final var partition = new TopicPartition(commands, 0);
    createTopics(commands, events);
    seedCommands(commands, 10);

    try (var a = consumer(group, "read_committed");
        var b = consumer(group, "read_committed");
        var current = producer(uniqueName("l2-current"));
        var stale = producer(uniqueName("l2-stale"))) {
      a.subscribe(List.of(commands));
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (a.assignment().isEmpty() && System.nanoTime() < deadline) {
        a.poll(Duration.ofMillis(150));
      }
      assertTrue(a.assignment().contains(partition));
      final ConsumerGroupMetadata staleGeneration = a.groupMetadata();
      assertTrue(staleGeneration.generationId() >= 0);

      b.subscribe(List.of(commands));
      while (System.nanoTime() < deadline) {
        b.poll(Duration.ofMillis(150));
        a.poll(Duration.ofMillis(150));
        final boolean exactlyOneAssigned =
            (a.assignment().equals(Set.of(partition)) && b.assignment().isEmpty())
                || (b.assignment().equals(Set.of(partition)) && a.assignment().isEmpty());
        if (a.groupMetadata().generationId() > staleGeneration.generationId()
            && b.groupMetadata().generationId() == a.groupMetadata().generationId()
            && exactlyOneAssigned) {
          break;
        }
      }
      assertTrue(b.groupMetadata().generationId() > staleGeneration.generationId());
      assertEquals(a.groupMetadata().generationId(), b.groupMetadata().generationId());
      // With one partition and two current members, one has no assignment.
      final ConsumerGroupMetadata unassigned =
          a.assignment().isEmpty() ? a.groupMetadata() : b.groupMetadata();
      assertTrue(a.assignment().isEmpty() || b.assignment().isEmpty());

      current.initTransactions();
      current.beginTransaction();
      append(current, events, "member-without-partition");
      stageOffset(current, commands, 4, unassigned);
      current.commitTransaction();
      assertEquals(4, committedNext(commands, group));

      stale.initTransactions();
      stale.beginTransaction();
      append(stale, events, "old-group-generation");
      try {
        stageOffset(stale, commands, 2, staleGeneration);
        stale.commitTransaction();
        fail("stale consumer generation transaction unexpectedly committed");
      } catch (org.apache.kafka.clients.consumer.CommitFailedException expected) {
        stale.abortTransaction();
      }
      assertEquals(4, committedNext(commands, group));
      assertEquals(
          List.of("member-without-partition"), values(events, "read_committed", 1));
    }
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void rejoinedFormerOwnerCanRegressOffsetWithFreshGroupGenerationAndLateInit()
      throws Exception {
    final String commands = uniqueName("l2-rejoin-commands");
    final String events = uniqueName("l2-rejoin-events");
    final String group = uniqueName("l2-rejoin-group");
    final String sharedIdentity = uniqueName("l2-rejoin-transaction");
    final var partition = new TopicPartition(commands, 0);
    createTopics(commands, events);
    seedCommands(commands, 10);

    try (var formerOwner = consumer(group, "read_committed");
        var newOwner = consumer(group, "read_committed");
        var delayedFormerProducer = producer(sharedIdentity);
        var newOwnerProducer = producer(sharedIdentity)) {
      formerOwner.subscribe(List.of(commands));
      awaitAssigned(formerOwner, partition);
      final int firstGeneration = formerOwner.groupMetadata().generationId();
      assertTrue(firstGeneration >= 0);
      formerOwner.unsubscribe();

      newOwner.subscribe(List.of(commands));
      awaitAssigned(newOwner, partition);
      final ConsumerGroupMetadata ownerMetadata = newOwner.groupMetadata();
      assertTrue(ownerMetadata.generationId() > firstGeneration);
      newOwnerProducer.initTransactions();
      newOwnerProducer.beginTransaction();
      append(newOwnerProducer, events, "B-current-owner");
      stageOffset(newOwnerProducer, commands, 4, ownerMetadata);
      newOwnerProducer.commitTransaction();
      assertEquals(4, committedNext(commands, group));

      // If a new holder leaves or loses membership, a process that lost its
      // Kubernetes Lease can still rejoin Kafka's group independently.
      // Kafka cannot infer that the formerly valid A no longer owns the Lease.
      newOwner.unsubscribe();
      formerOwner.subscribe(List.of(commands));
      awaitAssigned(formerOwner, partition);
      final ConsumerGroupMetadata rejoinedMetadata = formerOwner.groupMetadata();
      assertTrue(rejoinedMetadata.generationId() > ownerMetadata.generationId());

      // A constructed its producer before B but initializes it after B.
      delayedFormerProducer.initTransactions();
      requireBrokerFencing(newOwnerProducer, events, false);
      delayedFormerProducer.beginTransaction();
      append(delayedFormerProducer, events, "A-rejoined-stale-owner");
      stageOffset(delayedFormerProducer, commands, 2, rejoinedMetadata);
      delayedFormerProducer.commitTransaction();

      assertEquals(2, committedNext(commands, group));
      assertEquals(
          List.of("B-current-owner", "A-rejoined-stale-owner"),
          values(events, "read_committed", 2));
    }
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void distinctTransactionIdsAllowOldStagedOutputAfterConsumerGenerationChanges()
      throws Exception {
    final String commands = uniqueName("l2-old-staged-commands");
    final String events = uniqueName("l2-old-staged-events");
    final String group = uniqueName("l2-old-staged-group");
    final var partition = new TopicPartition(commands, 0);
    createTopics(commands, events);
    seedCommands(commands, 10);

    // Distinct transactional IDs test the tempting alternative of adding the
    // Lease generation to transactional.id to avoid reverse producer fencing.
    try (var previous = consumer(group, "read_committed");
        var current = consumer(group, "read_committed");
        var previousProducer = producer(uniqueName("l2-previous-transaction"));
        var currentProducer = producer(uniqueName("l2-current-transaction"))) {
      previous.subscribe(List.of(commands));
      awaitAssigned(previous, partition);
      previousProducer.initTransactions();
      previousProducer.beginTransaction();
      append(previousProducer, events, "A-staged-before-rebalance");
      stageOffset(previousProducer, commands, 2, previous.groupMetadata());
      System.out.println("L2_OLD_STAGED phase=old_offset_staged");

      // A's transaction remains open while its group membership is revoked.
      previous.unsubscribe();
      current.subscribe(List.of(commands));
      awaitAssigned(current, partition);
      System.out.println("L2_OLD_STAGED phase=new_owner_assigned");
      currentProducer.initTransactions();
      currentProducer.beginTransaction();
      append(currentProducer, events, "B-new-generation");

      // Negative control: staging offsets under a formerly valid generation
      // is NOT retroactively undone when Kafka group membership changes.
      // Distinct transactional IDs avoid reverse PID fencing but preserve
      // this old in-flight transaction, even after a new holder is assigned.
      previousProducer.commitTransaction();
      System.out.println("L2_OLD_STAGED phase=old_commit_after_new_generation");
      stageOffset(currentProducer, commands, 4, current.groupMetadata());
      currentProducer.commitTransaction();
      System.out.println("L2_OLD_STAGED phase=new_commit_complete");
      assertEquals(4, committedNext(commands, group));
      assertEquals(
          List.of("A-staged-before-rebalance", "B-new-generation"),
          values(events, "read_committed", 2));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void stableOffsetFetchResolvesPriorTransactionBeforeNewOwnerReplays(boolean commitPrevious)
      throws Exception {
    final String commands = uniqueName("l2-stable-commands");
    final String events = uniqueName("l2-stable-events");
    final String group = uniqueName("l2-stable-group");
    final String previousId = uniqueName("l2-stable-previous");
    final var partition = new TopicPartition(commands, 0);
    createTopics(commands, events);
    seedCommands(commands, 8);
    final var previousProperties = producerProperties(previousId);
    previousProperties.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, "60000");

    try (var previous = consumer(group, "read_committed");
        var current = consumer(group, "read_committed");
        var previousProducer = new KafkaProducer<String, String>(previousProperties);
        var currentProducer = producer(uniqueName("l2-stable-current"))) {
      previous.subscribe(List.of(commands));
      awaitAssigned(previous, partition);
      previous.commitSync(Map.of(partition, new OffsetAndMetadata(0)));
      final var frozenPrevious = previous.groupMetadata();
      previousProducer.initTransactions();
      previousProducer.beginTransaction();
      append(previousProducer, events, "A");
      stageOffset(previousProducer, commands, 2, frozenPrevious);

      previous.unsubscribe();
      current.subscribe(List.of(commands));
      awaitAssigned(current, partition);
      assertTrue(current.groupMetadata().generationId() > frozenPrevious.generationId());
      // Assignment alone is not a stable recovery point; wait for old transaction markers.
      try {
        final var unresolved = current.committed(Set.of(partition), Duration.ofMillis(1200));
        assertTrue(unresolved.get(partition) == null,
            "an unresolved transaction cannot yield a stable activation offset");
      } catch (TimeoutException expected) {
        // The broker may withhold an unstable offset until the request expires.
      }
      if (commitPrevious) {
        previousProducer.commitTransaction();
      } else {
        previousProducer.abortTransaction();
      }
      final var stable = current.committed(Set.of(partition), Duration.ofSeconds(15))
          .get(partition);
      assertNotNull(stable, "a stable source offset must be explicitly present");
      final long next = stable.offset();
      assertEquals(commitPrevious ? 2L : 0L, next);
      current.seek(partition, next);
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
      boolean resumed = false;
      while (!resumed && System.nanoTime() < deadline) {
        final var records = current.poll(Duration.ofMillis(100)).records(partition);
        if (!records.isEmpty()) {
          assertEquals(next, records.getFirst().offset());
          resumed = true;
        }
      }
      assertTrue(resumed, "expected an actual command at the stable recovery offset");
      assertEquals(Set.of(partition), current.assignment());
      final var frozenCurrent = current.groupMetadata();
      currentProducer.initTransactions();

      previousProducer.beginTransaction();
      append(previousProducer, events, "A-late");
      assertThrows(
          CommitFailedException.class,
          () -> stageOffset(previousProducer, commands, 1, frozenPrevious));
      previousProducer.abortTransaction();
      currentProducer.beginTransaction();
      append(currentProducer, events, "B");
      // A delayed initialization with A's own ID cannot fence the distinct B producer.
      try (var delayedPrevious = producer(previousId)) {
        delayedPrevious.initTransactions();
      }
      assertEquals(Set.of(partition), current.assignment());
      assertEquals(frozenCurrent.generationId(), current.groupMetadata().generationId());
      stageOffset(currentProducer, commands, next + 1, frozenCurrent);
      currentProducer.commitTransaction();
      assertEquals(next + 1, committedNext(commands, group));
      final var expected = commitPrevious ? List.of("A", "B") : List.of("B");
      assertEquals(expected, values(events, "read_committed", expected.size()));
    }
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void revokedOwnerCanRegressStableOffsetByJoiningOnlyAnUnrelatedTopic()
      throws Exception {
    final String commands = uniqueName("l2-revived-commands");
    final String events = uniqueName("l2-revived-events");
    final String unrelated = uniqueName("l2-revived-unrelated");
    final String group = uniqueName("l2-revived-group");
    final var partition = new TopicPartition(commands, 0);
    final var unrelatedPartition = new TopicPartition(unrelated, 0);
    createTopics(commands, events, unrelated);
    seedCommands(commands, 10);

    try (var former = consumer(group, "read_committed");
        var current = consumer(group, "read_committed");
        var currentProducer = producer(uniqueName("l2-current-only"));
        var formerProducer = producer(uniqueName("l2-revived-only"))) {
      former.subscribe(List.of(commands));
      awaitAssigned(former, partition);
      former.unsubscribe();

      current.subscribe(List.of(commands));
      awaitAssigned(current, partition);
      current.commitSync(Map.of(partition, new OffsetAndMetadata(0)));
      assertEquals(
          0, current.committed(Set.of(partition), Duration.ofSeconds(15))
              .get(partition).offset());
      currentProducer.initTransactions();
      currentProducer.beginTransaction();
      append(currentProducer, events, "B-stable");
      stageOffset(currentProducer, commands, 4, current.groupMetadata());
      currentProducer.commitTransaction();
      assertEquals(
          4, current.committed(Set.of(partition), Duration.ofSeconds(15))
              .get(partition).offset());
      final int stableGeneration = current.groupMetadata().generationId();

      // Treat A as a former Lease holder; this broker fixture has no Lease API.
      // A cannot gain the command partition by joining only an unrelated topic,
      // but it can obtain a fresh generation under Kafka's own authority.
      former.subscribe(List.of(unrelated));
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline) {
        current.poll(Duration.ofMillis(150));
        former.poll(Duration.ofMillis(150));
        if (current.assignment().equals(Set.of(partition))
            && former.assignment().equals(Set.of(unrelatedPartition))
            && former.groupMetadata().generationId() > 0
            && former.groupMetadata().generationId() ==
                current.groupMetadata().generationId()) {
          break;
        }
      }
      assertEquals(Set.of(partition), current.assignment());
      assertEquals(Set.of(unrelatedPartition), former.assignment());
      assertTrue(former.groupMetadata().generationId() > stableGeneration);
      assertEquals(current.groupMetadata().generationId(),
          former.groupMetadata().generationId());

      formerProducer.initTransactions();
      formerProducer.beginTransaction();
      append(formerProducer, events, "A-revived");
      current.poll(Duration.ofMillis(100));
      former.poll(Duration.ofMillis(100));
      assertEquals(Set.of(partition), current.assignment());
      assertEquals(Set.of(unrelatedPartition), former.assignment());
      assertEquals(current.groupMetadata().generationId(),
          former.groupMetadata().generationId());
      stageOffset(formerProducer, commands, 2, former.groupMetadata());
      formerProducer.commitTransaction();

      // Broker-negative witness: a fresh group generation is not proof of
      // Matching's Lease authority, even with distinct transactional IDs.
      assertEquals(2, committedNext(commands, group));
      assertEquals(List.of("B-stable", "A-revived"), values(events, "read_committed", 2));
    }
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void unassignedCurrentGroupMemberCanReverseFenceAssignedOwnerAndRegressOffset()
      throws Exception {
    final String commands = uniqueName("l2-unassigned-commands");
    final String events = uniqueName("l2-unassigned-events");
    final String group = uniqueName("l2-unassigned-group");
    final String sharedIdentity = uniqueName("l2-unassigned-transaction");
    final var partition = new TopicPartition(commands, 0);
    createTopics(commands, events);
    seedCommands(commands, 10);

    try (var first = consumer(group, "read_committed");
        var second = consumer(group, "read_committed");
        var ownerProducer = producer(sharedIdentity);
        var delayedNonOwnerProducer = producer(sharedIdentity)) {
      first.subscribe(List.of(commands));
      awaitAssigned(first, partition);
      second.subscribe(List.of(commands));

      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline) {
        first.poll(Duration.ofMillis(150));
        second.poll(Duration.ofMillis(150));
        final boolean exactlyOneAssigned =
            (first.assignment().equals(Set.of(partition)) && second.assignment().isEmpty())
                || (second.assignment().equals(Set.of(partition)) && first.assignment().isEmpty());
        if (first.groupMetadata().generationId() >= 0
            && first.groupMetadata().generationId() == second.groupMetadata().generationId()
            && exactlyOneAssigned) {
          break;
        }
      }
      assertEquals(first.groupMetadata().generationId(), second.groupMetadata().generationId());
      final boolean firstIsAssigned = first.assignment().contains(partition);
      final KafkaConsumer<String, String> assigned = firstIsAssigned ? first : second;
      final KafkaConsumer<String, String> unassigned = firstIsAssigned ? second : first;
      assertEquals(Set.of(partition), assigned.assignment());
      assertTrue(unassigned.assignment().isEmpty());

      ownerProducer.initTransactions();
      ownerProducer.beginTransaction();
      append(ownerProducer, events, "B-assigned-owner");
      stageOffset(ownerProducer, commands, 4, assigned.groupMetadata());
      ownerProducer.commitTransaction();
      assertEquals(4, committedNext(commands, group));

      // The non-owner has a *current* group generation but no partition assignment.
      // Kafka Group membership is not the application Lease or ownership authority.
      delayedNonOwnerProducer.initTransactions();
      requireBrokerFencing(ownerProducer, events, false);
      delayedNonOwnerProducer.beginTransaction();
      append(delayedNonOwnerProducer, events, "A-current-unassigned");
      stageOffset(delayedNonOwnerProducer, commands, 2, unassigned.groupMetadata());
      delayedNonOwnerProducer.commitTransaction();

      assertEquals(Set.of(partition), assigned.assignment());
      // Negative witness, not a safety acceptance: Kafka commits the non-owner's
      // lower offset although the actual assigned consumer stayed assigned.
      assertEquals(2, committedNext(commands, group));
      assertEquals(
          List.of("B-assigned-owner", "A-current-unassigned"),
          values(events, "read_committed", 2));
    }
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void lateInitWithStaleGenerationCannotCommitOutputButFencesCurrentProducer()
      throws Exception {
    final String commands = uniqueName("l2-late-gen-commands");
    final String events = uniqueName("l2-late-gen-events");
    final String group = uniqueName("l2-late-gen-group");
    final String identity = uniqueName("l2-shared-id");
    final var partition = new TopicPartition(commands, 0);
    createTopics(commands, events);
    seedCommands(commands, 10);

    try (var previous = consumer(group, "read_committed");
        var current = consumer(group, "read_committed");
        var delayedOldProducer = producer(identity);
        var currentProducer = producer(identity)) {
      previous.subscribe(List.of(commands));
      awaitAssigned(previous, partition);
      final ConsumerGroupMetadata obsolete = previous.groupMetadata();
      previous.unsubscribe();

      current.subscribe(List.of(commands));
      awaitAssigned(current, partition);
      assertTrue(current.groupMetadata().generationId() > obsolete.generationId());
      currentProducer.initTransactions();
      currentProducer.beginTransaction();
      append(currentProducer, events, "B-valid-generation");
      stageOffset(currentProducer, commands, 4, current.groupMetadata());
      currentProducer.commitTransaction();
      assertEquals(4, committedNext(commands, group));

      // This call occurs after B's committed transaction: the old owner
      // acquires a newer producer epoch, but not a current group generation.
      delayedOldProducer.initTransactions();
      requireBrokerFencing(currentProducer, events, false);
      delayedOldProducer.beginTransaction();
      append(delayedOldProducer, events, "A-expired-generation");
      assertThrows(
          org.apache.kafka.clients.consumer.CommitFailedException.class,
          () -> stageOffset(delayedOldProducer, commands, 2, obsolete));
      delayedOldProducer.abortTransaction();
      assertEquals(4, committedNext(commands, group));
      assertEquals(List.of("B-valid-generation"), values(events, "read_committed", 1));
    }
  }
}
