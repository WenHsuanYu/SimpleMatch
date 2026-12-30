package com.simplematch.tradingquery.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import com.google.protobuf.ByteString;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.proto.v1.ArtifactIdentity;
import com.simplematch.proto.v1.EventMetadata;
import com.simplematch.proto.v1.Side;
import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.account.AccountCapacitySnapshot;
import com.simplematch.proto.v1.account.AccountLifecycleEvent;
import com.simplematch.proto.v1.account.AccountLifecycleState;
import com.simplematch.proto.v1.matching.MatchingEvent;
import com.simplematch.proto.v1.matching.MatchingEventType;
import com.simplematch.proto.v1.matching.OrderRested;
import com.simplematch.proto.v1.matching.TradeExecuted;
import com.simplematch.proto.v1.matching.TradeLeg;
import com.simplematch.proto.v1.matching.TradeLegState;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tradingquery.config.QueryProjectionConsumerConfiguration;
import com.simplematch.tradingquery.model.QueryExecutionHistory;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaConsumerFactoryCustomizer;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

/** Proves transactional read_committed delivery through the Query listener and real PostgreSQL. */
@EmbeddedKafka(partitions = 5, topics = {"matching.events", "account.lifecycle"},
    brokerProperties = {
      "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1"})
class QueryTransactionalMatchingBrokerTest {
  private static final String TOPIC = "matching.events";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
  private static final TopicPartition ACCOUNT_PARTITION =
      new TopicPartition("account.lifecycle", 0);
  private static final String ACCOUNT_ID = "0198a001-0000-7000-8000-0000000000aa";

  @Test
  @Timeout(120)
  void uncertainMatchingAckStopsAndRestartSeeksDurableHistory(
      EmbeddedKafkaBroker broker) throws Exception {
    final String group = "query-visible-history-" + UUID.randomUUID();
    try (var database = new QueryRuntimeTestDatabase();
        var producer = transactionalProducer(broker);
        var admin = Admin.create(Map.of(
            "bootstrap.servers", broker.getBrokersAsString()))) {
      database.install();
      final var source = database.source(Principal.QUERY_RUNTIME);
      final var jdbc = new JdbcTemplate(source);
      final var store = new JdbcProjectionStore(jdbc, MatchingTopologyProfile.FIVE_PARTITIONS);
      publishHistory(producer);
      final String topicId = admin.describeTopics(Set.of(TOPIC)).allTopicNames()
          .get(10, TimeUnit.SECONDS).get(TOPIC).topicId().toString();
      final var transactions = new DataSourceTransactionManager(source);
      final var failFirstAck = new AtomicBoolean(true);
      final var committedBeforeAck = new AtomicBoolean();
      try (var inspector = groupInspector(broker, group);
          var accountInspector = groupInspector(broker, group + "-account")) {
        inspector.assign(Set.of(PARTITION));
        inspector.commitSync(Map.of(PARTITION, new OffsetAndMetadata(8L)));
        new ApplicationContextRunner()
            .withInitializer(context -> context.getBeanFactory()
                .setConversionService(ApplicationConversionService.getSharedInstance()))
            .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
            .withUserConfiguration(QueryProjectionConsumerConfiguration.class,
                TransactionConfiguration.class)
            .withBean(ProjectionStore.class, () -> store)
            .withBean(ProjectionApplicationService.class,
                () -> new ProjectionApplicationService(store))
            .withBean(PlatformTransactionManager.class, () -> transactions)
            .withBean(Clock.class, Clock::systemUTC)
            .withBean(DefaultKafkaConsumerFactoryCustomizer.class, () -> factory ->
                failFirstMatchingAck(factory, store, failFirstAck, committedBeforeAck))
            .withPropertyValues(
                "spring.kafka.bootstrap-servers=" + broker.getBrokersAsString(),
                "spring.kafka.consumer.auto-offset-reset=earliest",
                "spring.kafka.consumer.enable-auto-commit=false",
                "spring.kafka.consumer.key-deserializer="
                    + "org.apache.kafka.common.serialization.StringDeserializer",
                "spring.kafka.consumer.value-deserializer="
                    + "org.apache.kafka.common.serialization.ByteArrayDeserializer",
                "spring.kafka.consumer.properties.isolation.level=read_committed",
                "spring.kafka.listener.ack-mode=manual_immediate",
                "simplematch.matching.topology-profile=FIVE_PARTITIONS",
                "simplematch.trading-query.matching-events.enabled=true",
                "simplematch.trading-query.matching-events.consumer-group=" + group,
                "simplematch.trading-query.account-lifecycle.enabled=true",
                "simplematch.trading-query.account-lifecycle.consumer-group=" + group + "-account")
            .run(context -> {
              assertThat(context).hasNotFailed();
              final var listener = context.getBean(KafkaListenerEndpointRegistry.class)
                  .getListenerContainer("query-service-matching-events");
              final var cursor = context.getBean(
                  "queryMatchingReadCursor", KafkaMatchingReadCursor.class);
              await().atMost(Duration.ofSeconds(20)).until(
                  () -> !failFirstAck.get() && !listener.isRunning()
                      && cursor.verifiedProgress().isEmpty());
              assertThat(committedBeforeAck).isTrue();
              assertThat(inspector.committed(Set.of(PARTITION), Duration.ofSeconds(2))
                  .get(PARTITION).offset()).isEqualTo(8L);
              assertThat(store.findOrder(orderId(2))).isPresent();
              assertThat(store.findOrder(orderId(3))).isEmpty();
              assertThat(store.freshness().partitions())
                  .filteredOn(partition -> TOPIC.equals(partition.sourceTopic())).singleElement()
                  .satisfies(partition -> {
                    assertThat(partition.lastProcessedOffset()).isEqualTo(2L);
                    assertThat(partition.recoveryState()).isEqualTo("READY");
                  });
              final var accountListener = context.getBean(KafkaListenerEndpointRegistry.class)
                  .getListenerContainer("query-service-account-lifecycle");
              await().atMost(Duration.ofSeconds(20)).until(() -> !accountListener.isRunning());
              awaitCommitted(accountInspector, ACCOUNT_PARTITION, 4L);
              accountListener.start();
              await().atMost(Duration.ofSeconds(20)).until(() -> !accountListener.isRunning());
              awaitCommitted(accountInspector, ACCOUNT_PARTITION, 4L);
              listener.start();
              awaitCommitted(inspector, PARTITION, 7L);
              assertThat(jdbc.queryForList(
                  "SELECT offset_value FROM query_service.projection_inbox "
                      + "WHERE source_topic = 'matching.events' ORDER BY offset_value",
                  Long.class)).containsExactly(2L, 4L);
              assertThat(jdbc.queryForList(
                  "SELECT offset_value FROM query_service.projection_inbox "
                      + "WHERE source_topic = 'account.lifecycle' ORDER BY offset_value",
                  Long.class)).containsExactly(0L, 1L, 3L);
              assertThat(store.findAccountCapacity(UUID.fromString(ACCOUNT_ID),
                  LocalDate.of(2026, 8, 11))).hasValueSatisfying(capacity -> {
                    assertThat(capacity.revision()).isEqualTo(5L);
                    assertThat(capacity.notional().available()).isEqualTo("9000.0000");
                  });
              assertThat(store.findAccountSummary(ACCOUNT_ID)).hasValueSatisfying(summary -> {
                assertThat(summary.lifecycleState()).isEqualTo("ACCOUNT_LIFECYCLE_STATE_RESERVED");
                assertThat(summary.reserved().notionalUnits()).isEqualTo(1000L);
              });
              assertThat(store.findOrder(orderId(1))).isEmpty();
              assertThat(store.findOrder(orderId(2))).isPresent();
              assertThat(store.findOrder(orderId(3))).isPresent();
              assertThat(store.findExecutions(orderId(2))).singleElement()
                  .satisfies(fill -> assertThat(fill.source().tradingDay())
                      .isEqualTo(LocalDate.of(2026, 8, 11)));
              assertThat(jdbc.queryForList(
                  "SELECT source_topic_id FROM query_service.projection_checkpoint "
                      + "WHERE source_topic = 'matching.events'", String.class))
                  .hasSize(5).containsOnly(topicId);
              assertThat(store.freshness().partitions())
                  .filteredOn(partition -> TOPIC.equals(partition.sourceTopic())).singleElement()
                  .satisfies(partition -> {
                    assertThat(partition.lastProcessedOffset()).isEqualTo(6L);
                    assertThat(partition.recoveryState()).isEqualTo("READY");
                  });
              assertThat(store.freshness().partitions())
                  .filteredOn(partition -> ACCOUNT_PARTITION.topic()
                      .equals(partition.sourceTopic()))
                  .singleElement().satisfies(partition -> {
                    assertThat(partition.lastProcessedOffset()).isEqualTo(3L);
                    assertThat(partition.recoveryState()).isEqualTo("GAP_DETECTED");
                  });
            });
      }
      // Only this test-owned broker and database are retired here, not a deployed session.
      final var history = new QueryExecutionHistory(LocalDate.of(2026, 8, 11),
          LocalDate.of(2026, 8, 12), null, null, 0, 100);
      final var account = UUID.fromString(ACCOUNT_ID);
      final var before = store.executionHistory(account, history);
      assertThat(before).hasSize(2);
      admin.deleteTopics(Set.of(TOPIC)).all().get(10, TimeUnit.SECONDS);
      await().atMost(Duration.ofSeconds(10)).until(
          () -> !admin.listTopics().names().get(5, TimeUnit.SECONDS).contains(TOPIC));
      final var owner = new JdbcTemplate(database.source(Principal.QUERY_MIGRATOR));
      owner.update("DELETE FROM query_service.order_read_model");
      assertThat(store.findOrder(orderId(2))).isEmpty();
      assertThat(store.executionHistory(account, history)).isEqualTo(before);
    }
  }

  private static <K, V> void failFirstMatchingAck(
      DefaultKafkaConsumerFactory<K, V> factory, ProjectionStore store,
      AtomicBoolean failFirstAck, AtomicBoolean committedBeforeAck) {
    factory.addPostProcessor(consumer -> {
      final var actual = spy(consumer);
      doAnswer(invocation -> {
        final Map<TopicPartition, OffsetAndMetadata> offsets = invocation.getArgument(0);
        if (offsets.containsKey(PARTITION) && failFirstAck.getAndSet(false)) {
          committedBeforeAck.set(store.findOrder(orderId(2)).isPresent()
              && store.freshness().partitions().stream().anyMatch(partition ->
                  TOPIC.equals(partition.sourceTopic())
                      && partition.lastProcessedOffset() == 2L
                      && "READY".equals(partition.recoveryState())));
          throw new CommitFailedException("fixture uncertain ACK");
        }
        return invocation.callRealMethod();
      }).when(actual).commitSync(anyMap(), any(Duration.class));
      return actual;
    });
  }

  private static void publishHistory(KafkaProducer<byte[], byte[]> producer) throws Exception {
    producer.initTransactions();
    producer.beginTransaction();
    publish(producer, 1, 0L);
    producer.abortTransaction();
    producer.beginTransaction();
    publish(producer, 2, 2L);
    producer.commitTransaction();
    producer.beginTransaction();
    publish(producer, 3, 4L);
    producer.commitTransaction();
    producer.beginTransaction();
    publish(producer, 2, 6L);
    producer.commitTransaction();
    final var accountEvent = AccountLifecycleEvent.newBuilder()
        .setMetadata(EventMetadata.newBuilder()
        .setEventId(UUID.randomUUID().toString()).setCreatedAtUnixMs(1000L)
            .setSourceService("account-service"))
        .setAccountId(ACCOUNT_ID).setOrderId(orderId(2))
        .setState(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED)
        .setReservedNotionalUnits(1000L).build();
    producer.beginTransaction();
    assertThat(producer.send(new ProducerRecord<>(ACCOUNT_PARTITION.topic(), 0,
        new byte[0], accountEvent.toByteArray())).get(10, TimeUnit.SECONDS).offset()).isZero();
    final var baseline = capacity(4, "0.0000", "10000.0000");
    publishCapacity(producer, baseline, 1);
    publishCapacity(producer, baseline, 2);
    publishCapacity(producer, capacity(5, "1000.0000", "9000.0000"), 3);
    publishCapacity(producer, capacity(7, "2000.0000", "8000.0000"), 4);
    publishCapacity(producer, capacity(6, "3000.0000", "7000.0000"), 5);
    producer.commitTransaction();
  }

  private static AccountLifecycleEvent capacity(long revision, String reserved, String available) {
    return AccountLifecycleEvent.newBuilder()
        .setMetadata(EventMetadata.newBuilder()
        .setEventId(UUID.randomUUID().toString()).setCreatedAtUnixMs(1000L)
            .setSourceService("account-service"))
        .setAccountId(ACCOUNT_ID)
        .setCapacity(AccountCapacitySnapshot.newBuilder()
            .setTradingDay("2026-08-11")
            .setRevision(revision).setApprovedNotional("10000.0000")
            .setReservedNotional(reserved).setUtilizedNotional("0.0000")
            .setAvailableNotional(available)).build();
  }

  private static void publishCapacity(KafkaProducer<byte[], byte[]> producer,
      AccountLifecycleEvent event, long offset) throws Exception {
    assertThat(producer.send(new ProducerRecord<>(ACCOUNT_PARTITION.topic(), 0,
        ACCOUNT_ID.getBytes(StandardCharsets.UTF_8), event.toByteArray()))
        .get(10, TimeUnit.SECONDS).offset()).isEqualTo(offset);
  }

  private static void publish(KafkaProducer<byte[], byte[]> producer, int id, long offset)
      throws Exception {
    final var commandId = UUID.fromString(String.format(
        "0198a001-0000-7000-8000-%012x", id));
    final byte[] eventId = MatchingEventKey.encode(commandId, 0);
    final var event = MatchingEvent.newBuilder()
        .setSchemaVersion(1).setEventId(ByteString.copyFrom(eventId))
        .setTradingSessionId("2026-08-11-regular").setPartitionId(0)
        .setSourceCommandId(commandId.toString()).setSourceInputOffset(id)
        .setOutputIndex(0)
        .setArtifactIdentity(ArtifactIdentity.newBuilder().setTradingDay("2026-08-11")
            .setContentSha256("a".repeat(64)))
        .setRoutingAlgorithmVersion("stable-least-loaded-v1")
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder().setOrderId(orderId(id))
            .setAccountId(ACCOUNT_ID)
            .setInstrument(VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330"))
            .setSide(Side.SIDE_BUY).setLeavesQuantityShares(100).setRestingPriceUnits(1_000_000));
    if (id == 3) {
      final var maker = TradeLeg.newBuilder().setOrderId(orderId(2)).setAccountId(ACCOUNT_ID)
          .setSide(Side.SIDE_BUY).setCumulativeQuantityShares(100)
          .setAveragePriceUnits(1_000_000).setResultingState(TradeLegState.TRADE_LEG_STATE_FILLED);
      event.setEventType(MatchingEventType.MATCHING_EVENT_TYPE_TRADE_EXECUTED)
          .setTradeExecuted(TradeExecuted.newBuilder()
              .setInstrument(event.getOrderRested().getInstrument())
              .setMaker(maker)
              .setTaker(maker.clone().setOrderId(orderId(3)).setSide(Side.SIDE_SELL))
              .setAggressorSide(Side.SIDE_SELL).setQuantityShares(100).setPriceUnits(1_000_000)
              .setExecutedAtUnixMs(1_786_410_000_321L));
    }
    final byte[] payload = event.build().toByteArray();
    assertThat(producer.send(new ProducerRecord<>(TOPIC, 0, eventId, payload))
        .get(10, TimeUnit.SECONDS).offset()).isEqualTo(offset);
  }

  private static String orderId(int id) {
    return String.format("0198a001-0000-7000-8000-%012x", 100 + id);
  }

  private static KafkaProducer<byte[], byte[]> transactionalProducer(EmbeddedKafkaBroker broker) {
    return new KafkaProducer<>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
        ProducerConfig.TRANSACTIONAL_ID_CONFIG, "query-visible-history"));
  }

  private static KafkaConsumer<byte[], byte[]> groupInspector(
      EmbeddedKafkaBroker broker, String group) {
    return new KafkaConsumer<>(Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
        ConsumerConfig.GROUP_ID_CONFIG, group,
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class));
  }

  private static void awaitCommitted(KafkaConsumer<byte[], byte[]> consumer,
      TopicPartition partition, long expected)
      throws InterruptedException {
    final long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    long committed = -1L;
    do {
      final var position = consumer.committed(Set.of(partition), Duration.ofSeconds(2))
          .get(partition);
      committed = position == null ? -1L : position.offset();
      if (committed == expected) {
        break;
      }
      Thread.sleep(50);
    } while (System.nanoTime() < deadline);
    assertThat(committed).isEqualTo(expected);
  }

  @Configuration(proxyBeanMethods = false)
  @EnableTransactionManagement
  static class TransactionConfiguration {}
}
