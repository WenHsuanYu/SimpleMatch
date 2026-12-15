package com.simplematch.queryservice.store;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.account.v2.AccountLifecycleState;
import com.simplematch.contracts.common.v2.EventMetadata;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.TwdNotional;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.queryservice.config.QueryProjectionConsumerConfiguration;
import com.simplematch.queryservice.runtime.QueryProjectionApplicationService;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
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
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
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
  void independentAccountAndMatchingListenersProjectCommittedHistory(
      EmbeddedKafkaBroker broker) throws Exception {
    final String group = "query-visible-history-" + UUID.randomUUID();
    try (var database = new QueryRuntimeTestDatabase();
        var producer = transactionalProducer(broker)) {
      database.install();
      final var source = database.source(Principal.QUERY_RUNTIME);
      final var jdbc = new JdbcTemplate(source);
      final var store = new JdbcQueryProjectionStore(jdbc);
      publishHistory(producer);
      final var transactions = new DataSourceTransactionManager(source);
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
            .withBean(QueryProjectionStore.class, () -> store)
            .withBean(QueryProjectionApplicationService.class,
                () -> new QueryProjectionApplicationService(store))
            .withBean(PlatformTransactionManager.class, () -> transactions)
            .withBean(Clock.class, Clock::systemUTC)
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
                "simplematch.matching.topology-profile=LOCAL_5_400",
                "simplematch.query-service.matching-events.enabled=true",
                "simplematch.query-service.matching-events.consumer-group=" + group,
                "simplematch.query-service.account-lifecycle.enabled=true",
                "simplematch.query-service.account-lifecycle.consumer-group=" + group + "-account")
            .run(context -> {
              assertThat(context).hasNotFailed();
              awaitCommitted(inspector, PARTITION, 7L);
              awaitCommitted(accountInspector, ACCOUNT_PARTITION, 1L);
              assertThat(jdbc.queryForList(
                  "SELECT offset_value FROM query_service.projection_inbox "
                      + "WHERE source_topic = 'matching.events' ORDER BY offset_value",
                  Long.class)).containsExactly(2L, 4L);
              assertThat(jdbc.queryForList(
                  "SELECT offset_value FROM query_service.projection_inbox "
                      + "WHERE source_topic = 'account.lifecycle'", Long.class))
                  .containsExactly(0L);
              assertThat(store.findAccountSummary(ACCOUNT_ID)).hasValueSatisfying(summary -> {
                assertThat(summary.lifecycleState()).isEqualTo("ACCOUNT_LIFECYCLE_STATE_RESERVED");
                assertThat(summary.reservedNotionalUnits()).isEqualTo(1000L);
              });
              assertThat(store.findOrder(orderId(1))).isEmpty();
              assertThat(store.findOrder(orderId(2))).isPresent();
              assertThat(store.findOrder(orderId(3))).isPresent();
              assertThat(jdbc.queryForObject(
                  "SELECT COUNT(*) FROM query_service.projection_checkpoint "
                      + "WHERE source_topic = 'matching.events' AND source_topic_id IS NOT NULL",
                  Long.class)).isEqualTo(5L);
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
                    assertThat(partition.lastProcessedOffset()).isZero();
                    assertThat(partition.recoveryState()).isEqualTo("READY");
                  });
            });
      }
    }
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
        .setMetadata(EventMetadata.newBuilder().setSchemaVersion("v2")
            .setEventId(UUID.randomUUID().toString()).setCreatedAtUnixMs(1000L)
            .setSourceService("account-service"))
        .setAccountId(ACCOUNT_ID).setOrderId(orderId(2)).setReservationId(orderId(2))
        .setState(AccountLifecycleState.ACCOUNT_LIFECYCLE_STATE_RESERVED)
        .setReservedNotional(TwdNotional.newBuilder().setUnits(1000L)).build();
    producer.beginTransaction();
    assertThat(producer.send(new ProducerRecord<>(ACCOUNT_PARTITION.topic(), 0,
        new byte[0], accountEvent.toByteArray())).get(10, TimeUnit.SECONDS).offset()).isZero();
    producer.commitTransaction();
  }

  private static void publish(KafkaProducer<byte[], byte[]> producer, int id, long offset)
      throws Exception {
    final var commandId = UUID.fromString(String.format(
        "0198a001-0000-7000-8000-%012x", id));
    final byte[] eventId = MatchingEventIdentityV1.eventId(
        "2026-08-11-regular", 0, commandId, 0);
    final byte[] payload = MatchingEvent.newBuilder()
        .setSchemaVersion(1).setIdentityVersion(1).setEventId(ByteString.copyFrom(eventId))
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
            .setSide(Side.SIDE_BUY).setLeavesQuantityShares(100).setRestingPriceUnits(1_000_000))
        .build().toByteArray();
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
