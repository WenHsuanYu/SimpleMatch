package com.simplematch.quickfixgateway.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.QuarantineEvidence;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.contracts.common.v2.OrderType;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.TimeInForce;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.config.QuickFixGatewayFinalMatchingEventConfiguration;
import com.simplematch.quickfixgateway.fix.FixSessionMessageSender;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventFixDeliveryApplicationService;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventFixDeliveryHandler;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventFixDeliveryOutcome;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventFixDeliveryPlanner;
import com.simplematch.quickfixgateway.matching.QuickFixFinalMatchingEventStatus;
import com.simplematch.quickfixgateway.store.JdbcFinalFixDeliveryStore;
import com.simplematch.quickfixgateway.support.QuickFixGatewayTestDatabase;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import com.simplematch.quickfixgateway.wal.RawFixMessage;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalMetadata;
import com.simplematch.quickfixgateway.wal.WalOrderReference;
import com.simplematch.quickfixgateway.wal.WalOrderTerms;
import com.simplematch.quickfixgateway.wal.WalRecord;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;
import quickfix.SessionID;

/** Verifies native final-event bytes reach QuickFIX's real application transaction. */
@EmbeddedKafka(partitions = 5, topics = "matching.events",
    brokerProperties = {"transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1"})
class FinalMatchingEventFixConsumerTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);
  private static final String EVENT_ID_HEX =
      "436c95c15c97744324aaaf0cfd6cd27b371839e944df9ae40ebab37a207cbb6f";
  private static final byte[] EVENT_ID = HexFormat.of().parseHex(EVENT_ID_HEX);
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String MAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000011";
  private static final String TAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000012";

  private QuickFixGatewayTestDatabase directTestDatabase;
  private JdbcTemplate jdbcTemplate;
  private TransactionTemplate transactions;

  private void usePostgres() throws Exception {
    directTestDatabase = new QuickFixGatewayTestDatabase();
    directTestDatabase.install();
    final var dataSource = directTestDatabase.source(Principal.QUICKFIX_RUNTIME);
    jdbcTemplate = new JdbcTemplate(dataSource);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
  }

  @AfterEach
  void closeDirectTestDatabase() {
    if (directTestDatabase != null) {
      directTestDatabase.close();
    }
  }

  @Test
  // Includes the disposable database startup budget as well as individual Kafka deadlines.
  @Timeout(240)
  void nativeTradeRollbackAndReplayCommitOnlyAfterPostgres(EmbeddedKafkaBroker broker)
      throws Exception {
    final var partition = new TopicPartition("matching.events", 0);
    final String group = "quickfix-test-" + UUID.randomUUID();
    final byte[] payload = nativeTradePayload();
    try (var database = new QuickFixGatewayTestDatabase();
        var producer = new KafkaProducer<>(
            Map.of("bootstrap.servers", broker.getBrokersAsString()),
            new ByteArraySerializer(), new ByteArraySerializer());
        var inspector = new KafkaConsumer<>(Map.of(
            "bootstrap.servers", broker.getBrokersAsString(),
            "group.id", group, "enable.auto.commit", false),
            new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      database.install();
      final var runtime = database.source(Principal.QUICKFIX_RUNTIME);
      final var observer = new JdbcTemplate(database.source(Principal.QUICKFIX_RUNTIME));
      assertThat(observer.queryForObject("SELECT current_user", String.class))
          .isEqualTo(Principal.QUICKFIX_RUNTIME.role());
      final var migrator = new JdbcTemplate(database.source(Principal.QUICKFIX_MIGRATOR));
      migrator.execute(
          """
          ALTER TABLE quickfix_gateway.matching_consumer_progress
          ADD CONSTRAINT fixture_reject_progress CHECK (last_processed_offset <> 0)
          """);
      assertThat(producer.send(new ProducerRecord<>(
          partition.topic(), partition.partition(), EVENT_ID, payload))
          .get(10, TimeUnit.SECONDS).offset()).isZero();
      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var position = new DeliveryPosition(partition.topic(), partition.partition(), 0);
            final var status = context.getBean(QuickFixFinalMatchingEventStatus.class);
            await(
                "rollback quarantine at offset 0",
                () -> status.quarantinePosition().filter(position::equals).isPresent());
            assertThat(committedOffset(inspector, partition)).isEqualTo(-1);
            assertThat(quarantineReason(observer, 0)).contains("fixture_reject_progress");
            assertFactCounts(observer, 0, 0, 0);
            context
                .getBean(KafkaListenerEndpointRegistry.class)
                .getListenerContainers()
                .forEach(container -> container.stop());
            migrator.execute(
                """
                ALTER TABLE quickfix_gateway.matching_consumer_progress
                DROP CONSTRAINT fixture_reject_progress
                """);
            context.getBean(FinalMatchingEventFixConsumer.class).resume(position, CLOCK.millis());
          });

      final var gates = List.of(new CommitGate(), new CommitGate());
      final var commits = new AtomicInteger();
      final var manager = new DataSourceTransactionManager(runtime);
      manager.setTransactionExecutionListeners(List.of(new TransactionExecutionListener() {
        @Override
        public void afterCommit(TransactionExecution transaction, Throwable failure) {
          if (failure == null) {
            final int index = commits.getAndIncrement();
            if (index < gates.size()) {
              gates.get(index).observe();
            }
          }
        }
      }));
      listenerContext(broker, group, runtime, manager).run(context -> {
        final List<Map<String, Object>> intents;
        try {
          assertThat(context).hasNotFailed();
          gates.getFirst().awaitCommit();
          assertCommittedTrade(observer, 0);
          intents = deliveryFacts(observer);
          assertThat(intents).hasSize(2);
          assertThat(intents).extracting(row -> row.get("delivery_id")).doesNotHaveDuplicates();
          assertThat(intents).extracting(row -> row.get("recipient_order_id"))
              .containsExactly(MAKER_ORDER_ID, TAKER_ORDER_ID);
          assertThat(intents).extracting(row -> row.get("exec_id")).doesNotHaveDuplicates();
          assertThat(committedOffset(inspector, partition)).isEqualTo(-1);
          gates.getFirst().release();
          await("Kafka committed-next 1", () -> observesCommittedOffset(inspector, partition, 1));
          assertThat(producer.send(new ProducerRecord<>(
              partition.topic(), partition.partition(), EVENT_ID, payload))
              .get(10, TimeUnit.SECONDS).offset()).isEqualTo(1);
          gates.getLast().awaitCommit();
          assertCommittedTrade(observer, 1);
          assertThat(deliveryFacts(observer)).isEqualTo(intents);
          assertThat(committedOffset(inspector, partition)).isEqualTo(1);
          gates.getLast().release();
          await("Kafka committed-next 2", () -> observesCommittedOffset(inspector, partition, 2));
        } finally {
          gates.forEach(CommitGate::release);
        }
        final var original = MatchingEvent.parseFrom(payload);
        final byte[] conflicting = original.toBuilder().setTradeExecuted(
            original.getTradeExecuted().toBuilder()
                .setPriceUnits(original.getTradeExecuted().getPriceUnits() + 1))
            .build().toByteArray();
        assertThat(producer.send(new ProducerRecord<>(
            partition.topic(), partition.partition(), EVENT_ID, conflicting))
            .get(10, TimeUnit.SECONDS).offset()).isEqualTo(2);
        final var conflict = new DeliveryPosition(partition.topic(), partition.partition(), 2);
        final var status = context.getBean(QuickFixFinalMatchingEventStatus.class);
        await("conflict quarantine at offset 2",
            () -> status.quarantinePosition().filter(conflict::equals).isPresent());
        assertThat(committedOffset(inspector, partition)).isEqualTo(2);
        assertCommittedTrade(observer, 1);
        assertThat(deliveryFacts(observer)).isEqualTo(intents);
        assertThat(quarantineReason(observer, 2))
            .contains("matching event identity has conflicting payload bytes");
        assertThat(commits).hasValue(2);
      });
    }
  }

  @Test
  @Timeout(240)
  void transactionalHistorySkipsAbortedWritesAndPreservesExactlyTwoFixIntents(
      EmbeddedKafkaBroker broker) throws Exception {
    verifyTransactionalHistory(broker, false);
  }

  @Test
  @Timeout(240)
  void transactionalHistoryRewindsAheadGroupOffsetToDurablePredecessor(
      EmbeddedKafkaBroker broker) throws Exception {
    verifyTransactionalHistory(broker, true);
  }

  private void verifyTransactionalHistory(EmbeddedKafkaBroker broker, boolean groupAhead)
      throws Exception {
    final String topic = "matching.events." + UUID.randomUUID();
    final var partition = new TopicPartition(topic, 0);
    final String group = "quickfix-transactional-" + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final byte[] payload = nativeTradePayload();
    try (var database = new QuickFixGatewayTestDatabase();
        var producer = new KafkaProducer<>(Map.of(
            "bootstrap.servers", broker.getBrokersAsString(), "transactional.id", group),
            new ByteArraySerializer(), new ByteArraySerializer());
        var inspector = new KafkaConsumer<>(Map.of(
            "bootstrap.servers", broker.getBrokersAsString(),
            "group.id", group, "enable.auto.commit", false),
            new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      database.install();
      final var runtime = database.source(Principal.QUICKFIX_RUNTIME);
      final var observer = new JdbcTemplate(runtime);
      producer.initTransactions();
      producer.beginTransaction();
      assertThat(producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, payload))
          .get(10, TimeUnit.SECONDS).offset()).isZero();
      producer.abortTransaction();
      producer.beginTransaction();
      assertThat(producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, payload))
          .get(10, TimeUnit.SECONDS).offset()).isEqualTo(2);
      producer.commitTransaction();
      producer.beginTransaction();
      assertThat(producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, payload))
          .get(10, TimeUnit.SECONDS).offset()).isEqualTo(4);
      producer.commitTransaction();

      if (groupAhead) {
        inspector.assign(List.of(partition));
        inspector.commitSync(Map.of(partition, new OffsetAndMetadata(4L)));
        assertThat(committedOffset(inspector, partition)).isEqualTo(4L);
      }
      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .withPropertyValues("simplematch.quickfix-gateway.final-matching-events.topic=" + topic)
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var status = context.getBean(QuickFixFinalMatchingEventStatus.class);
            await("committed visible history or unexpected quarantine",
                () -> status.quarantinePosition().isPresent()
                    || observesCommittedOffset(inspector, partition, 5));
            assertThat(status.quarantinePosition()).isEmpty();
            assertThat(committedOffset(inspector, partition)).isEqualTo(5);
            assertCommittedTrade(observer, 4);
            assertThat(deliveryFacts(observer)).allSatisfy(
                intent -> assertThat(intent.get("source_offset")).isEqualTo(2L));
          });
    }
  }

  private ApplicationContextRunner listenerContext(
      EmbeddedKafkaBroker broker, String group, DriverManagerDataSource runtime,
      DataSourceTransactionManager manager) {
    return new ApplicationContextRunner()
        .withInitializer(context -> {
          context.getBeanFactory()
              .setConversionService(ApplicationConversionService.getSharedInstance());
          try {
            for (var source : new YamlPropertySourceLoader().load(
                "quickfix-config", new ClassPathResource("application.yaml"))) {
              context.getEnvironment().getPropertySources().addLast(source);
            }
          } catch (IOException failure) {
            throw new UncheckedIOException(failure);
          }
        })
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(QuickFixGatewayFinalMatchingEventConfiguration.class,
            TransactionConfiguration.class)
        .withPropertyValues(
            "spring.kafka.bootstrap-servers=" + broker.getBrokersAsString(),
            "simplematch.quickfix-gateway.final-matching-events.consumer-group=" + group,
            "simplematch.quickfix-gateway.final-matching-events.enabled=true",
            "simplematch.quickfix-gateway.final-matching-events.maximum-attempts=1")
        .withBean(JdbcTemplate.class, () -> new JdbcTemplate(runtime))
        .withBean(Clock.class, () -> CLOCK)
        .withBean(MatchingTopologyProfile.class, () -> MatchingTopologyProfile.LOCAL_5_400)
        .withBean(OrderSessionRegistry.class, this::orderRegistry)
        // Isolate the listener's durable acceptance from asynchronous FIX socket dispatch.
        .withBean(TaskScheduler.class, () -> mock(TaskScheduler.class))
        .withBean(FixSessionMessageSender.class, () -> mock(FixSessionMessageSender.class))
        .withBean(PlatformTransactionManager.class, () -> manager);
  }

  @Configuration(proxyBeanMethods = false)
  @EnableTransactionManagement
  static class TransactionConfiguration {}

  private static long committedOffset(KafkaConsumer<byte[], byte[]> inspector,
      TopicPartition partition) {
    final var offset = inspector.committed(Set.of(partition), Duration.ofSeconds(2)).get(partition);
    return offset == null ? -1 : offset.offset();
  }

  /** A transient read timeout is not a committed offset or a completed observation. */
  private static boolean observesCommittedOffset(KafkaConsumer<byte[], byte[]> inspector,
      TopicPartition partition, long expected) {
    try {
      return committedOffset(inspector, partition) == expected;
    } catch (TimeoutException unavailable) {
      return false;
    }
  }

  private static void await(String description, BooleanSupplier condition)
      throws InterruptedException {
    final long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(50);
    }
    assertThat(condition.getAsBoolean()).as(description).isTrue();
  }

  private static final class CommitGate {
    private final CountDownLatch committed = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    void observe() {
      committed.countDown();
      try {
        if (!released.await(20, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Commit observation was not released");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted commit observation", interrupted);
      }
    }

    void awaitCommit() throws InterruptedException {
      assertThat(committed.await(15, TimeUnit.SECONDS))
          .as("physical PostgreSQL commit observed before listener returns").isTrue();
    }

    void release() {
      released.countDown();
    }
  }

  private static String quarantineReason(JdbcTemplate observer, long offset) {
    return observer.queryForObject(
        """
        SELECT reason FROM quickfix_gateway.matching_consumer_quarantines
        WHERE partition_id=0 AND offset_value=? AND status='QUARANTINED'
        """,
        String.class,
        offset);
  }

  private static List<Map<String, Object>> deliveryFacts(JdbcTemplate observer) {
    return observer.queryForList(
        """
        SELECT encode(delivery_id, 'hex') AS delivery_id,
          recipient_order_id::text AS recipient_order_id, exec_id, session_id,
          source_offset, last_price_units, status
        FROM quickfix_gateway.fix_delivery_intents ORDER BY delivery_index
        """);
  }

  private static void assertCommittedTrade(JdbcTemplate observer, long offset) {
    assertFactCounts(observer, 1, 2, 1);
    assertThat(
            observer.queryForObject(
                "SELECT last_processed_offset FROM quickfix_gateway.matching_consumer_progress "
                    + "WHERE partition_id = 0",
                Long.class))
        .isEqualTo(offset);
  }

  private static void assertFactCounts(
      JdbcTemplate observer, int inbox, int intents, int progress) {
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM quickfix_gateway.matching_event_inbox", Integer.class))
        .isEqualTo(inbox);
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM quickfix_gateway.fix_delivery_intents", Integer.class))
        .isEqualTo(intents);
    assertThat(observer.queryForObject(
        "SELECT COUNT(*) FROM quickfix_gateway.matching_consumer_progress "
            + "WHERE last_processed_offset >= 0", Integer.class))
        .isEqualTo(progress);
  }

  @Test
  @Timeout(240)
  void concurrentReplaysKeepTheLosingPostgresTransactionUsable() throws Exception {
    usePostgres();
    final var envelope = FinalMatchingEventEnvelope.parse(nativeTradePayload());
    final var handler = realHandler();
    try (var gate = directTestDatabase.login(Principal.QUICKFIX_MIGRATOR)) {
      gate.setAutoCommit(false);
      try (var statement = gate.createStatement()) {
        statement.execute("LOCK TABLE quickfix_gateway.matching_event_inbox IN SHARE MODE");
      }
      try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
        final Callable<FinalMatchingEventFixDeliveryOutcome> deliver =
            () -> handler.persist(envelope, 0, 0L);
        final var first = workers.submit(deliver);
        final var second = workers.submit(deliver);
        try {
          await("both Gateway inbox inserts blocked", () -> jdbcTemplate.queryForObject(
              "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype = 'relation' "
                  + "AND relation = 'quickfix_gateway.matching_event_inbox'::regclass",
              Integer.class) >= 2);
        } finally {
          gate.rollback();
        }
        assertThat(List.of(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS)))
            .containsExactlyInAnyOrder(FinalMatchingEventFixDeliveryOutcome.APPLIED,
                FinalMatchingEventFixDeliveryOutcome.DUPLICATE);
      }
    }
    assertThat(count("matching_event_inbox")).isOne();
    assertThat(count("fix_delivery_intents")).isEqualTo(2);
    assertThat(new JdbcFinalFixDeliveryStore(jdbcTemplate).loadLastProcessedOffsets())
        .isEqualTo(Map.of(0, 0L));
  }

  @Test
  @Timeout(240)
  void verifiedRetryRequiresExactLastEventAndPreservesDeliveryIntents(
      EmbeddedKafkaBroker broker) throws Exception {
    usePostgres();
    final var store = new JdbcFinalFixDeliveryStore(jdbcTemplate);
    final var service = new FinalMatchingEventFixDeliveryApplicationService(
        store, new FinalMatchingEventFixDeliveryPlanner(orderRegistry()), CLOCK);
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var partition = new TopicPartition(topic, 0);
    final var assigned = List.of(partition, new TopicPartition(topic, 1),
        new TopicPartition(topic, 2), new TopicPartition(topic, 3),
        new TopicPartition(topic, 4));
    final var properties = Map.<String, Object>of(
        "bootstrap.servers", broker.getBrokersAsString());
    final var cursor = new KafkaMatchingReadCursor(properties, topic, 5, store::pinAndLoad);
    final var envelope = FinalMatchingEventEnvelope.parse(nativeTradePayload());
    try (var kafka = new KafkaConsumer<>(Map.of(
        "bootstrap.servers", broker.getBrokersAsString(), "enable.auto.commit", false,
        "isolation.level", "read_committed", "auto.offset.reset", "none"),
        new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      assertThat(cursor.verifiedProgress()).isEmpty();
      kafka.assign(assigned);
      cursor.onPartitionsAssigned(kafka, assigned);
      assertThat(cursor.verifiedProgress().orElseThrow().sourceTopicId()).isNotBlank();
      try (var producer = new KafkaProducer<>(properties,
          new ByteArraySerializer(), new ByteArraySerializer())) {
        producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, envelope.rawValue()))
            .get(10, TimeUnit.SECONDS);
        producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, envelope.rawValue()))
            .get(10, TimeUnit.SECONDS);
      }
      final List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
      await("two visible records", () -> {
        kafka.poll(Duration.ofMillis(100)).forEach(records::add);
        return records.size() == 2;
      });
      final var first = cursor.positionFor(kafka, records.getFirst());
      assertThat(transactions.<FinalMatchingEventFixDeliveryOutcome>execute(
          ignored -> service.persistVerified(envelope, first)))
          .isEqualTo(FinalMatchingEventFixDeliveryOutcome.APPLIED);
      assertThat(transactions.<FinalMatchingEventFixDeliveryOutcome>execute(
          ignored -> service.persistVerified(envelope, first)))
          .isEqualTo(FinalMatchingEventFixDeliveryOutcome.DUPLICATE);
      assertThatThrownBy(() -> realHandler().persist(envelope, 0, 1L))
          .isInstanceOf(IllegalStateException.class);
      final var event = MatchingEvent.parseFrom(envelope.rawValue());
      final var conflict = FinalMatchingEventEnvelope.parse(event.toBuilder().setTradeExecuted(
          event.getTradeExecuted().toBuilder()
              .setPriceUnits(event.getTradeExecuted().getPriceUnits() + 1))
          .build().toByteArray());
      assertThatThrownBy(() ->
          transactions.execute(ignored -> service.persistVerified(conflict, first)))
          .isInstanceOf(IllegalStateException.class);
      cursor.acknowledged(first);
      final var second = cursor.positionFor(kafka, records.getLast());
      assertThat(transactions.<FinalMatchingEventFixDeliveryOutcome>execute(
          ignored -> service.persistVerified(envelope, second)))
          .isEqualTo(FinalMatchingEventFixDeliveryOutcome.DUPLICATE);
      assertThatThrownBy(() ->
          transactions.execute(ignored -> service.persistVerified(envelope, first)))
          .isInstanceOf(IllegalStateException.class);
      assertThat(store.loadLastProcessedOffsets()).isEqualTo(Map.of(0, 1L));
      assertThat(count("matching_event_inbox")).isOne();
      assertThat(store.findPending(10)).hasSize(2)
          .allSatisfy(intent -> assertThat(intent.sourceOffset()).isZero());
      // A cooperative reassignment can retain every partition and report none as new.
      cursor.onPartitionsAssigned(kafka, List.of());
      assertThat(cursor.verifiedProgress().orElseThrow().durableNextOffsets())
          .isEqualTo(Map.of(0, 2L, 1, 0L, 2, 0L, 3, 0L, 4, 0L));
      assertThatThrownBy(() -> cursor.positionFor(kafka, records.getLast()))
          .isInstanceOf(IllegalStateException.class);
      cursor.onPartitionsLost(kafka, assigned);
      assertThat(cursor.verifiedProgress()).isEmpty();
      assertThatThrownBy(() -> cursor.positionFor(kafka, records.getLast()))
          .isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  void disjointAssignmentsCannotPinDifferentTopicInstances() throws Exception {
    usePostgres();
    final var store = new JdbcFinalFixDeliveryStore(jdbcTemplate);

    assertThat(store.pinAndLoad("first-topic", Set.of(1))).isEqualTo(Map.of(1, 0L));
    assertThatThrownBy(() -> store.pinAndLoad("other-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(store.pinAndLoad("first-topic", Set.of(0, 1)))
        .isEqualTo(Map.of(0, 0L, 1, 0L));
    assertThat(count("matching_consumer_progress")).isEqualTo(5);
    assertThat(store.loadLastProcessedOffsets()).isEmpty();
  }

  @Test
  void rawDeliveryCannotMutatePinnedEmptyHistory() throws Exception {
    usePostgres();
    final var store = new JdbcFinalFixDeliveryStore(jdbcTemplate);
    final var envelope = FinalMatchingEventEnvelope.parse(nativeTradePayload());
    assertThat(store.pinAndLoad("pinned-topic", Set.of(0))).isEqualTo(Map.of(0, 0L));

    assertThatThrownBy(() -> realHandler().persist(envelope, 0, 0))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_event_inbox")).isZero();
    assertThat(count("fix_delivery_intents")).isZero();
    assertThat(store.pinAndLoad("pinned-topic", Set.of(0))).isEqualTo(Map.of(0, 0L));
    assertThat(store.loadLastProcessedOffsets()).isEmpty();
  }

  @Test
  void unpinnedRawHistoryRollsBackEntireTopicPin() throws Exception {
    usePostgres();
    final var store = new JdbcFinalFixDeliveryStore(jdbcTemplate);
    store.advanceProgress(1, 0, CLOCK.millis());

    assertThatThrownBy(() -> store.pinAndLoad("first-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_consumer_progress")).isOne();
    assertThat(store.loadLastProcessedOffsets()).isEqualTo(Map.of(1, 0L));
  }

  @Test
  @Timeout(240)
  void uncertainAcknowledgmentDoesNotQuarantineCommittedFinalEvent(
      EmbeddedKafkaBroker broker) throws Exception {
    usePostgres();
    final var quarantines = new RecordingQuarantineStore();
    final var status = new QuickFixFinalMatchingEventStatus();
    final var acknowledgment = mock(Acknowledgment.class);
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var assigned = java.util.stream.IntStream.range(0, 5)
        .mapToObj(id -> new TopicPartition(topic, id)).toList();
    final var properties = Map.<String, Object>of(
        "bootstrap.servers", broker.getBrokersAsString());
    final var cursor = new KafkaMatchingReadCursor(properties, topic, 5,
        new JdbcFinalFixDeliveryStore(jdbcTemplate)::pinAndLoad);
    final var finalEventConsumer = new FinalMatchingEventFixConsumer(
        realHandler(), controller(quarantines, 1), status,
        MatchingTopologyProfile.LOCAL_5_400, cursor);
    doThrow(new IllegalStateException("fixture ACK outage")).when(acknowledgment).acknowledge();

    try (var kafka = new KafkaConsumer<>(Map.of(
        "bootstrap.servers", broker.getBrokersAsString(), "enable.auto.commit", false,
        "isolation.level", "read_committed", "auto.offset.reset", "none"),
        new ByteArrayDeserializer(), new ByteArrayDeserializer());
        var producer = new KafkaProducer<>(properties,
            new ByteArraySerializer(), new ByteArraySerializer())) {
      kafka.assign(assigned);
      cursor.onPartitionsAssigned(kafka, assigned);
      assertThat(cursor.verifiedProgress()).isPresent();
      producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, nativeTradePayload()))
          .get(10, TimeUnit.SECONDS);
      final List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
      await("visible record", () -> {
        kafka.poll(Duration.ofMillis(100)).forEach(records::add);
        return records.size() == 1;
      });
      assertThatThrownBy(() ->
          finalEventConsumer.onMatchingEvent(records.getFirst(), acknowledgment, kafka))
          .isInstanceOf(IllegalStateException.class).hasMessage("fixture ACK outage");
      assertThat(cursor.verifiedProgress()).isEmpty();
    }
    assertCommittedTrade(jdbcTemplate, 0);
    assertThat(status.quarantinePosition()).isEmpty();
    assertThat(quarantines.evidence).isEmpty();
  }

  @Test
  void missingKafkaOffsetCannotAcknowledgeDuplicateFixDelivery() throws Exception {
    usePostgres();
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final Consumer<?, ?> kafkaConsumer = mockConsumer();
    final FinalMatchingEventFixConsumer finalEventConsumer =
        new FinalMatchingEventFixConsumer(
            realHandler(),
            controller(new RecordingQuarantineStore(), 2),
            new QuickFixFinalMatchingEventStatus(),
            MatchingTopologyProfile.LOCAL_5_400,
            mock(KafkaMatchingReadCursor.class));

    finalEventConsumer.onRawMatchingEvent(record(EVENT_ID), acknowledgment, kafkaConsumer);
    finalEventConsumer.onRawMatchingEvent(
        new ConsumerRecord<>("matching.events", 0, 2L, EVENT_ID, nativeTradePayload()),
        acknowledgment, kafkaConsumer);

    verify(acknowledgment, times(1)).acknowledge();
    verify(kafkaConsumer).seek(new TopicPartition("matching.events", 0), 2L);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT last_processed_offset FROM quickfix_gateway.matching_consumer_progress "
            + "WHERE partition_id = 0", Long.class)).isEqualTo(0L);
    assertThat(count("fix_delivery_intents")).isEqualTo(2);
    assertThat(count("matching_event_inbox")).isEqualTo(1);
  }

  @Test
  void conflictingEventBytesCannotAcknowledgeOrCreateAnotherFixIntent() throws Exception {
    usePostgres();
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final Consumer<?, ?> kafkaConsumer = mockConsumer();
    final FinalMatchingEventFixConsumer finalEventConsumer =
        new FinalMatchingEventFixConsumer(
            realHandler(),
            controller(new RecordingQuarantineStore(), 2),
            new QuickFixFinalMatchingEventStatus(),
            MatchingTopologyProfile.LOCAL_5_400,
            mock(KafkaMatchingReadCursor.class));

    final byte[] original = nativeTradePayload();
    final MatchingEvent event = MatchingEvent.parseFrom(original);
    final byte[] conflicting = event.toBuilder()
        .setTradeExecuted(event.getTradeExecuted().toBuilder()
            .setPriceUnits(event.getTradeExecuted().getPriceUnits() + 1L).build())
        .build().toByteArray();
    finalEventConsumer.onRawMatchingEvent(
        new ConsumerRecord<>("matching.events", 0, 0L, EVENT_ID, original),
        acknowledgment, kafkaConsumer);
    finalEventConsumer.onRawMatchingEvent(
        new ConsumerRecord<>("matching.events", 0, 1L, EVENT_ID, conflicting),
        acknowledgment, kafkaConsumer);

    verify(acknowledgment, times(1)).acknowledge();
    verify(kafkaConsumer).seek(new TopicPartition("matching.events", 0), 1L);
    assertThat(jdbcTemplate.queryForObject(
        "SELECT last_processed_offset FROM quickfix_gateway.matching_consumer_progress "
            + "WHERE partition_id=0", Long.class)).isEqualTo(0L);
    assertThat(count("fix_delivery_intents")).isEqualTo(2);
    assertThat(count("matching_event_inbox")).isEqualTo(1);
  }

  @Test
  void restoredQuarantineStopsDeliveryBeforeApplicationTransaction() throws IOException {
    final RecordingQuarantineStore quarantines = new RecordingQuarantineStore();
    final FinalMatchingEventFixDeliveryHandler handler =
        mock(FinalMatchingEventFixDeliveryHandler.class);
    final CriticalDeliveryController controller = controller(quarantines, 2);
    final DeliveryPosition blocked = new DeliveryPosition("matching.events", 0, 0L);
    controller.restoreQuarantines(List.of(blocked));
    final QuickFixFinalMatchingEventStatus status = new QuickFixFinalMatchingEventStatus();
    status.recordQuarantined(blocked);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final Consumer<?, ?> kafkaConsumer = mockConsumer();
    final FinalMatchingEventFixConsumer finalEventConsumer =
        new FinalMatchingEventFixConsumer(
            handler, controller, status, MatchingTopologyProfile.LOCAL_5_400,
            mock(KafkaMatchingReadCursor.class));
    final TopicPartition topicPartition = new TopicPartition("matching.events", 0);

    finalEventConsumer.onRawMatchingEvent(record(EVENT_ID), acknowledgment, kafkaConsumer);

    verify(kafkaConsumer).seek(topicPartition, 0L);
    verify(kafkaConsumer).pause(List.of(topicPartition));
    verify(acknowledgment, never()).acknowledge();
    verifyNoInteractions(handler);
  }

  @Test
  void quarantinesWhenTheKafkaKeyDisagreesWithNativePayloadIdentity() throws IOException {
    final RecordingQuarantineStore quarantines = new RecordingQuarantineStore();
    final FinalMatchingEventFixDeliveryHandler handler =
        mock(FinalMatchingEventFixDeliveryHandler.class);
    final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    final Consumer<?, ?> kafkaConsumer = mockConsumer();
    final FinalMatchingEventFixConsumer finalEventConsumer =
        new FinalMatchingEventFixConsumer(
            handler,
            controller(quarantines, 2),
            new QuickFixFinalMatchingEventStatus(),
            MatchingTopologyProfile.LOCAL_5_400,
            mock(KafkaMatchingReadCursor.class));
    final ConsumerRecord<byte[], byte[]> record = record(new byte[32]);
    final TopicPartition topicPartition = new TopicPartition("matching.events", 0);

    finalEventConsumer.onRawMatchingEvent(record, acknowledgment, kafkaConsumer);
    finalEventConsumer.onRawMatchingEvent(record, acknowledgment, kafkaConsumer);

    verify(kafkaConsumer).seek(topicPartition, 0L);
    verify(kafkaConsumer).pause(List.of(topicPartition));
    verify(acknowledgment, never()).acknowledge();
    verifyNoInteractions(handler);
    assertThat(quarantines.evidence)
        .singleElement()
        .satisfies(evidence -> assertThat(evidence.record().eventId()).isEqualTo(EVENT_ID_HEX));
  }

  private FinalMatchingEventFixDeliveryHandler realHandler() {
    final OrderSessionRegistry registry = orderRegistry();
    final FinalMatchingEventFixDeliveryApplicationService service =
        new FinalMatchingEventFixDeliveryApplicationService(
            new JdbcFinalFixDeliveryStore(jdbcTemplate),
            new FinalMatchingEventFixDeliveryPlanner(registry),
            CLOCK);
    return new FinalMatchingEventFixDeliveryHandler() {
      @Override
      public FinalMatchingEventFixDeliveryOutcome persist(
          FinalMatchingEventEnvelope envelope, int partition, long offset) {
        return transactions.execute(status -> service.persist(envelope, partition, offset));
      }

      @Override
      public FinalMatchingEventFixDeliveryOutcome persistVerified(
          FinalMatchingEventEnvelope envelope, KafkaMatchingReadCursor.ReadPosition position) {
        return transactions.execute(status -> service.persistVerified(envelope, position));
      }
    };
  }

  private OrderSessionRegistry orderRegistry() {
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    register(registry, MAKER_ORDER_ID, Side.SIDE_SELL, "M-1");
    register(registry, TAKER_ORDER_ID, Side.SIDE_BUY, "T-1");
    return registry;
  }

  private void register(
      OrderSessionRegistry registry, String orderId, Side side, String clientOrderId) {
    registry.registerAcceptedOrder(
        new SessionID("FIX.4.4", "SIMPLEMATCH", "CLIENT"),
        new WalRecord(
            new WalMetadata(
                WalMetadata.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID().toString(),
                1L,
                "quickfix-gateway"),
            new FixSessionIdentity("CLIENT", "SIMPLEMATCH", "FIX.4.4:SIMPLEMATCH->CLIENT"),
            new WalOrderReference(orderId, clientOrderId, "", ACCOUNT_ID),
            new WalCommand.NewOrder(
                new WalOrderTerms(
                    "2330",
                    side,
                    "100",
                    "100",
                    OrderType.ORDER_TYPE_LIMIT,
                    TimeInForce.TIME_IN_FORCE_ROD)),
            new RawFixMessage("raw")),
        'A');
  }

  private CriticalDeliveryController controller(
      RecordingQuarantineStore quarantines, int attempts) {
    return new CriticalDeliveryController(
        "quickfix-final-matching-events",
        attempts,
        "Correct Gateway delivery, then resume the same topic partition and offset.",
        CLOCK,
        quarantines);
  }

  private int count(String table) {
    return jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM quickfix_gateway." + table, Integer.class);
  }

  private Consumer<?, ?> mockConsumer() {
    return mock(Consumer.class);
  }

  private ConsumerRecord<byte[], byte[]> record(byte[] key) throws IOException {
    return new ConsumerRecord<>("matching.events", 0, 0L, key, nativeTradePayload());
  }

  private byte[] nativeTradePayload() throws IOException {
    try (InputStream stream =
        getClass()
            .getResourceAsStream(
                "/native-routing-fixtures/cpp-matching-trade-executed-v1.hex")) {
      if (stream == null) {
        throw new IOException("missing native TRADE_EXECUTED fixture");
      }
      final String encoded =
          new String(stream.readAllBytes(), StandardCharsets.US_ASCII).replaceAll("\\s", "");
      return HexFormat.of().parseHex(encoded);
    }
  }

  private static final class RecordingQuarantineStore implements QuarantineStore {
    private final List<QuarantineEvidence> evidence = new ArrayList<>();

    @Override
    public void save(QuarantineEvidence quarantine) {
      evidence.add(quarantine);
    }

    @Override
    public void markRecovered(DeliveryPosition position, long recoveredAtUnixMs) {
      // This test only verifies creation of evidence for the exact blocked record.
    }
  }
}
