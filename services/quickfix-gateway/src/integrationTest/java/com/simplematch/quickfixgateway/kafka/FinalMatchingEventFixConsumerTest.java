package com.simplematch.quickfixgateway.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.matching.runtime.v1.DeterministicEventConflictException;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventFixtures;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.quickfixgateway.config.GatewayMatchingEventConfiguration;
import com.simplematch.quickfixgateway.domain.OrderSide;
import com.simplematch.quickfixgateway.domain.OrderType;
import com.simplematch.quickfixgateway.domain.TimeInForce;
import com.simplematch.quickfixgateway.fix.FixSessionMessageSender;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.matching.MatchingEventDeliveryService;
import com.simplematch.quickfixgateway.matching.MatchingEventDeliveryHandler;
import com.simplematch.quickfixgateway.matching.DeliveryOutcome;
import com.simplematch.quickfixgateway.matching.FixDeliveryPlanner;
import com.simplematch.quickfixgateway.matching.MatchingEventConsumerStatus;
import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import com.simplematch.quickfixgateway.support.QuickFixGatewayTestDatabase;
import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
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
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.test.jdbc.JdbcTestUtils;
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
      "0198a00100007000800000000000000200000000";
  private static final byte[] EVENT_ID = HexFormat.of().parseHex(EVENT_ID_HEX);
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";
  private static final String MAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000011";
  private static final String TAKER_ORDER_ID = "0198a001-0000-7000-8000-000000000012";

  private static DriverManagerDataSource sharedDirectDataSource;
  private JdbcTemplate jdbcTemplate;
  private TransactionTemplate transactions;

  private void usePostgres() {
    if (sharedDirectDataSource == null) {
      sharedDirectDataSource = PostgresTestDatabase.create("quickfix-gateway");
      Flyway.configure()
          .dataSource(sharedDirectDataSource)
          .schemas("quickfix_gateway")
          .defaultSchema("quickfix_gateway")
          .locations("classpath:db/migration/quickfix-gateway")
          .load()
          .migrate();
    }
    jdbcTemplate = new JdbcTemplate(sharedDirectDataSource);
    JdbcTestUtils.deleteFromTables(
        jdbcTemplate,
        "quickfix_gateway.fix_delivery_intents",
        "quickfix_gateway.matching_event_inbox",
        "quickfix_gateway.matching_consumer_progress",
        "quickfix_gateway.matching_consumer_quarantines");
    transactions =
        new TransactionTemplate(new DataSourceTransactionManager(sharedDirectDataSource));
  }

  @AfterEach
  void closeDirectTestDatabase() {
    // Shared JVM-wide PostgresTestDatabase is reused across methods.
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
      final var position = new DeliveryPosition(partition.topic(), partition.partition(), 0);
      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var status = context.getBean(MatchingEventConsumerStatus.class);
            await(
                "rollback quarantine at offset 0",
                () -> status.quarantinePosition().filter(position::equals).isPresent());
            assertThat(committedOffset(inspector, partition)).isEqualTo(-1);
            assertThat(quarantineReason(observer, 0)).contains("fixture_reject_progress");
            assertFactCounts(observer, 0, 0, 0);
          });
      migrator.execute(
          """
          ALTER TABLE quickfix_gateway.matching_consumer_progress
          DROP CONSTRAINT fixture_reject_progress
          """);
      final var repair = new JdbcMatchingEventQuarantineStore(
          JdbcClient.create(migrator));
      repair.markRecovered("quickfix-final-matching-events", position, CLOCK.millis());
      assertThat(repair.loadOpenPositions("quickfix-final-matching-events")).isEmpty();

      final var gates = List.of(new CommitGate(), new CommitGate());
      final var commits = new AtomicInteger();
      final var manager = new DataSourceTransactionManager(runtime);
      manager.setTransactionExecutionListeners(List.of(new TransactionExecutionListener() {
        @Override
        public void afterCommit(TransactionExecution transaction, Throwable failure) {
          // The shared manager also commits source pinning before any final event is delivered.
          if (failure == null && (MatchingEventDeliveryService.class.getName()
              + ".persistEvent").equals(transaction.getTransactionName())) {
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
        final var status = context.getBean(MatchingEventConsumerStatus.class);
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
  void transactionalHistoryRewindsAheadGroupOffsetAndSkipsAbortedWrites(EmbeddedKafkaBroker broker)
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

      inspector.assign(List.of(partition));
      inspector.commitSync(Map.of(partition, new OffsetAndMetadata(4L)));
      assertThat(committedOffset(inspector, partition)).isEqualTo(4L);
      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .withPropertyValues("simplematch.quickfix-gateway.final-matching-events.topic=" + topic)
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var status = context.getBean(MatchingEventConsumerStatus.class);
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
        .withUserConfiguration(GatewayMatchingEventConfiguration.class,
            TransactionConfiguration.class)
        .withPropertyValues(
            "spring.kafka.bootstrap-servers=" + broker.getBrokersAsString(),
            "simplematch.quickfix-gateway.final-matching-events.consumer-group=" + group,
            "simplematch.quickfix-gateway.final-matching-events.enabled=true",
            "simplematch.quickfix-gateway.final-matching-events.delivery.maximum-attempts=1")
        .withBean(JdbcTemplate.class, () -> new JdbcTemplate(runtime))
        .withBean(JdbcClient.class, () -> JdbcClient.create(runtime))
        .withBean(Clock.class, () -> CLOCK)
        .withBean(MatchingTopologyProfile.class, () -> MatchingTopologyProfile.FIVE_PARTITIONS)
        .withBean(OrderSessionRegistry.class, this::orderRegistry)
        // Isolate the listener's durable acceptance from asynchronous FIX socket dispatch.
        .withBean(TaskScheduler.class, () -> mock(TaskScheduler.class))
        .withBean(FixSessionMessageSender.class, () -> mock(FixSessionMessageSender.class))
        .withBean(PlatformTransactionManager.class, () -> manager)
        .withBean(TransactionTemplate.class, () -> new TransactionTemplate(manager));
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

  private static void await(String description, BooleanSupplier condition) {
    org.awaitility.Awaitility.await(description)
        .atMost(Duration.ofSeconds(15))
        .pollInterval(Duration.ofMillis(50))
        .until(condition::getAsBoolean);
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
        SELECT encode(event_id, 'hex') AS event_id,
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
  void concurrentReplaysKeepTheLosingPostgresTransactionUsable(
      EmbeddedKafkaBroker broker) throws Exception {
    usePostgres();
    final var envelope = FinalMatchingEventEnvelope.parse(nativeTradePayload());
    final var delivery = ProtobufMatchingEventDecoder.fromEnvelope(envelope);
    final var handler = realHandler();
    final var store = new JdbcFixDeliveryStore(
        jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS);
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var partition = new TopicPartition(topic, 0);
    final var properties = Map.<String, Object>of(
        "bootstrap.servers", broker.getBrokersAsString());
    final var cursor =
        new KafkaMatchingReadCursor(
            properties,
            new KafkaMatchingReadCursor.SourceTopic(topic, 5),
            store::pinAndLoadPartitions);
    try (var kafka = new KafkaConsumer<>(Map.of(
        "bootstrap.servers", broker.getBrokersAsString(), "enable.auto.commit", false,
        "isolation.level", "read_committed", "auto.offset.reset", "none"),
        new ByteArrayDeserializer(), new ByteArrayDeserializer());
        var producer = new KafkaProducer<>(properties,
            new ByteArraySerializer(), new ByteArraySerializer());
        var gate = sharedDirectDataSource.getConnection()) {
      kafka.assign(List.of(partition));
      cursor.onPartitionsAssigned(kafka, List.of(partition));
      producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, envelope.rawValue()))
          .get(10, TimeUnit.SECONDS);
      final var record = KafkaTestUtils.getSingleRecord(kafka, topic, Duration.ofSeconds(15));
      final var position = cursor.positionFor(kafka, record);
      gate.setAutoCommit(false);
      new JdbcTemplate(new SingleConnectionDataSource(gate, true))
          .execute("LOCK TABLE quickfix_gateway.matching_event_inbox IN SHARE MODE");
      try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
        final Callable<DeliveryOutcome> deliver =
            () -> handler.persistEvent(delivery, position);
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
            .containsExactlyInAnyOrder(DeliveryOutcome.APPLIED,
                DeliveryOutcome.DUPLICATE);
      }
    }
    assertThat(count("matching_event_inbox")).isOne();
    assertThat(count("fix_delivery_intents")).isEqualTo(2);
    assertThat(new JdbcFixDeliveryStore(
        jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS)
        .loadCommittedOffsets())
        .isEqualTo(Map.of(0, 0L));
  }

  @Test
  @Timeout(240)
  void verifiedRetryRequiresExactLastEventAndPreservesDeliveryIntents(
      EmbeddedKafkaBroker broker) throws Exception {
    usePostgres();
    final var store = new JdbcFixDeliveryStore(
        jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS);
    final var service = new MatchingEventDeliveryService(
        store, new FixDeliveryPlanner(orderRegistry()), CLOCK);
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var partition = new TopicPartition(topic, 0);
    final var assigned = List.of(partition, new TopicPartition(topic, 1),
        new TopicPartition(topic, 2), new TopicPartition(topic, 3),
        new TopicPartition(topic, 4));
    final var properties = Map.<String, Object>of(
        "bootstrap.servers", broker.getBrokersAsString());
    final var cursor =
        new KafkaMatchingReadCursor(
            properties,
            new KafkaMatchingReadCursor.SourceTopic(topic, 5),
            store::pinAndLoadPartitions);
    final var envelope = FinalMatchingEventEnvelope.parse(nativeTradePayload());
    final var delivery = ProtobufMatchingEventDecoder.fromEnvelope(envelope);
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
      assertThat(transactions.<DeliveryOutcome>execute(
          ignored -> service.persistEvent(delivery, first)))
          .isEqualTo(DeliveryOutcome.APPLIED);
      assertThat(transactions.<DeliveryOutcome>execute(
          ignored -> service.persistEvent(delivery, first)))
          .isEqualTo(DeliveryOutcome.DUPLICATE);
      final var event = MatchingEvent.parseFrom(envelope.rawValue());
      final var conflict = ProtobufMatchingEventDecoder.fromEnvelope(
          FinalMatchingEventEnvelope.parse(event.toBuilder().setTradeExecuted(
              event.getTradeExecuted().toBuilder()
                  .setPriceUnits(event.getTradeExecuted().getPriceUnits() + 1))
              .build().toByteArray()));
      assertThatThrownBy(() ->
          transactions.execute(ignored -> service.persistEvent(conflict, first)))
          .isInstanceOf(DeterministicEventConflictException.class);
      cursor.acknowledged(first);
      final var second = cursor.positionFor(kafka, records.getLast());
      assertThat(transactions.<DeliveryOutcome>execute(
          ignored -> service.persistEvent(delivery, second)))
          .isEqualTo(DeliveryOutcome.DUPLICATE);
      assertThatThrownBy(() ->
          transactions.execute(ignored -> service.persistEvent(delivery, first)))
          .isInstanceOf(IllegalStateException.class);
      assertThat(store.loadCommittedOffsets()).isEqualTo(Map.of(0, 1L));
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
  void disjointAssignmentsCannotPinDifferentTopicInstances(EmbeddedKafkaBroker broker)
      throws Exception {
    usePostgres();
    final var store = new JdbcFixDeliveryStore(
        jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS);
    final String firstTopic = "matching.events." + UUID.randomUUID();
    final String otherTopic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(firstTopic, 5, (short) 1),
        new NewTopic(otherTopic, 5, (short) 1));
    try (var admin = Admin.create(Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
      final var descriptions = admin.describeTopics(List.of(firstTopic, otherTopic))
          .allTopicNames().get(10, TimeUnit.SECONDS);
      final String firstTopicId = descriptions.get(firstTopic).topicId().toString();
      final String otherTopicId = descriptions.get(otherTopic).topicId().toString();
      assertThat(firstTopicId).isNotEqualTo(otherTopicId);
      assertThat(store.pinAndLoadPartitions(firstTopicId, Set.of(1))).isEqualTo(Map.of(1, 0L));
      assertThatThrownBy(() -> store.pinAndLoadPartitions(otherTopicId, Set.of(0)))
          .isInstanceOf(IllegalStateException.class);
      assertThat(store.pinAndLoadPartitions(firstTopicId, Set.of(0, 1)))
          .isEqualTo(Map.of(0, 0L, 1, 0L));
    }
    assertThat(count("matching_consumer_progress")).isEqualTo(5);
    assertThat(store.loadCommittedOffsets()).isEmpty();
  }

  @Test
  void unpinnedLegacyHistoryRollsBackEntireTopicPin() throws Exception {
    usePostgres();
    final var store = new JdbcFixDeliveryStore(
        jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS);
    jdbcTemplate.update(
        """
        INSERT INTO quickfix_gateway.matching_consumer_progress
          (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms)
        VALUES ('quickfix-final-matching-events', 1, 0, ?)
        """, CLOCK.millis());

    assertThatThrownBy(() -> store.pinAndLoadPartitions("first-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    assertThat(count("matching_consumer_progress")).isOne();
    assertThat(store.loadCommittedOffsets()).isEqualTo(Map.of(1, 0L));
  }

  @Test
  @Timeout(240)
  void uncertainAcknowledgmentDoesNotQuarantineCommittedFinalEvent(
      EmbeddedKafkaBroker broker) throws Exception {
    usePostgres();
    final var deliveryController =
        new CriticalDeliveryController(
            new CriticalDeliveryController.RetryPolicy(
                "quickfix-final-matching-events",
                1,
                "Repair and resume the exact offset."),
            CLOCK,
            new JdbcMatchingEventQuarantineStore(JdbcClient.create(jdbcTemplate)));
    final var status = new MatchingEventConsumerStatus();
    final var acknowledgment = mock(Acknowledgment.class);
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final var assigned = java.util.stream.IntStream.range(0, 5)
        .mapToObj(id -> new TopicPartition(topic, id)).toList();
    final var properties = Map.<String, Object>of(
        "bootstrap.servers", broker.getBrokersAsString());
    final var cursor =
        new KafkaMatchingReadCursor(
            properties,
            new KafkaMatchingReadCursor.SourceTopic(topic, 5),
            new JdbcFixDeliveryStore(
                jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS)
                ::pinAndLoadPartitions);
    final var finalEventConsumer = new KafkaMatchingEventConsumer(
        realHandler(), deliveryController, status, cursor);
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
      assertThatThrownBy(() -> cursor.positionFor(kafka, records.getFirst()))
          .isInstanceOf(IllegalStateException.class);
      cursor.onPartitionsAssigned(kafka, assigned);
      assertThat(cursor.verifiedProgress().orElseThrow().durableNextOffsets())
          .containsEntry(0, 1L);
      assertThat(kafka.position(new TopicPartition(topic, 0))).isEqualTo(1L);
    }
    assertCommittedTrade(jdbcTemplate, 0);
    assertThat(status.quarantinePosition()).isEmpty();
    assertThat(count("matching_consumer_quarantines")).isZero();
  }

  @Test
  @Timeout(240)
  void restoredInvalidKeyQuarantineDoesNotBlockHealthyPartition(EmbeddedKafkaBroker broker)
      throws Exception {
    final String topic = "matching.events." + UUID.randomUUID();
    broker.addTopics(new NewTopic(topic, 5, (short) 1));
    final String group = "quickfix-quarantine-" + UUID.randomUUID();
    final var poison = new TopicPartition(topic, 1);
    final var healthy = new TopicPartition(topic, 0);
    final var blocked = new DeliveryPosition(topic, 1, 0);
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
      final var observer = new JdbcTemplate(runtime);
      producer.send(new ProducerRecord<>(topic, 1, new byte[32], payload))
          .get(10, TimeUnit.SECONDS);
      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .withPropertyValues("simplematch.quickfix-gateway.final-matching-events.topic=" + topic)
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var status = context.getBean(MatchingEventConsumerStatus.class);
            await("invalid transport quarantined",
                () -> status.quarantinePosition().filter(blocked::equals).isPresent());
            assertThat(committedOffset(inspector, poison)).isEqualTo(-1);
            assertFactCounts(observer, 0, 0, 0);
            assertThat(observer.queryForMap(
                """
                SELECT encode(event_id, 'hex') AS event_id, reason
                FROM quickfix_gateway.matching_consumer_quarantines
                WHERE partition_id = 1 AND offset_value = 0 AND status = 'QUARANTINED'
                """)).containsEntry("event_id", EVENT_ID_HEX)
                .hasEntrySatisfying("reason", reason ->
                    assertThat(reason.toString()).contains("Kafka key must equal eventId bytes"));
          });

      listenerContext(broker, group, runtime, new DataSourceTransactionManager(runtime))
          .withPropertyValues("simplematch.quickfix-gateway.final-matching-events.topic=" + topic)
          .run(context -> {
            assertThat(context).hasNotFailed();
            final var status = context.getBean(MatchingEventConsumerStatus.class);
            assertThat(status.quarantinePosition()).contains(blocked);
            producer.send(new ProducerRecord<>(topic, 0, EVENT_ID, payload))
                .get(10, TimeUnit.SECONDS);
            await("healthy partition committed despite restored quarantine",
                () -> observesCommittedOffset(inspector, healthy, 1));
            assertCommittedTrade(observer, 0);
            assertThat(committedOffset(inspector, poison)).isEqualTo(-1);
            assertThat(status.quarantinePosition()).contains(blocked);
            assertThat(observer.queryForObject(
                "SELECT last_processed_offset FROM quickfix_gateway.matching_consumer_progress "
                    + "WHERE partition_id = 1", Long.class)).isEqualTo(-1L);
          });
    }
  }

  private MatchingEventDeliveryHandler realHandler() {
    final OrderSessionRegistry registry = orderRegistry();
    final MatchingEventDeliveryService service =
        new MatchingEventDeliveryService(
            new JdbcFixDeliveryStore(
                jdbcTemplate, transactions, MatchingTopologyProfile.FIVE_PARTITIONS),
            new FixDeliveryPlanner(registry),
            CLOCK);
    return (envelope, position) ->
        transactions.execute(status -> service.persistEvent(envelope, position));
  }

  private OrderSessionRegistry orderRegistry() {
    final OrderSessionRegistry registry = new OrderSessionRegistry();
    register(registry, MAKER_ORDER_ID, OrderSide.SELL, "M-1");
    register(registry, TAKER_ORDER_ID, OrderSide.BUY, "T-1");
    return registry;
  }

  private void register(
      OrderSessionRegistry registry, String orderId, OrderSide side, String clientOrderId) {
    registry.registerAcceptedOrder(
        orderId,
        new SessionID("FIX.4.4", "XTAI", "T123401"),
        new WalRecord(
            new WalMetadata(
                SimpleMatchUuids.uuidV7().toString(),
                1L,
                "quickfix-gateway"),
            new FixSessionIdentity("T123401", "XTAI", "FIX.4.4:XTAI->T123401"),
            new WalOrderReference(orderId, clientOrderId, "", ACCOUNT_ID, "1234"),
            new WalCommand.NewOrder(
                new WalOrderTerms(
                    "2330",
                    side,
                    "100",
                    "100",
                    OrderType.LIMIT,
                    TimeInForce.ROD))),
        'A');
  }

  private int count(String table) {
    return JdbcTestUtils.countRowsInTable(jdbcTemplate, "quickfix_gateway." + table);
  }

  private byte[] nativeTradePayload() {
    return MatchingEventFixtures.tradeExecuted().toByteArray();
  }
}
