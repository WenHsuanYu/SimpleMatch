package com.simplematch.queryservice.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.protobuf.ByteString;
import com.simplematch.contracts.common.v2.Side;
import com.simplematch.contracts.common.v2.VenueInstrument;
import com.simplematch.contracts.matching.runtime.v1.ArtifactIdentity;
import com.simplematch.contracts.matching.runtime.v1.MatchingEvent;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventIdentityV1;
import com.simplematch.contracts.matching.runtime.v1.MatchingEventType;
import com.simplematch.contracts.matching.runtime.v1.OrderRested;
import com.simplematch.queryservice.kafka.QueryProjectionKafkaConsumer;
import com.simplematch.queryservice.runtime.QueryProjectionApplicationService;
import com.simplematch.queryservice.store.QueryProjectionGapException;
import com.simplematch.queryservice.store.QueryProjectionSource;
import com.simplematch.queryservice.store.QueryProjectionStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.ApplicationListener;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

/** Actual embedded-broker evidence that the Matching-only error handler stops on a gap. */
@EmbeddedKafka(partitions = 1, topics = "matching.events")
class QueryMatchingKafkaListenerBrokerTest {
  private static final String TOPIC = "matching.events";
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-08-11T00:00:00Z"), ZoneOffset.UTC);

  @Test
  @Timeout(60)
  void failedMatchingRecordStopsContainerAndDoesNotCommitPastTheGap(
      EmbeddedKafkaBroker broker) throws Exception {
    final String group = "query-matching-gap-" + UUID.randomUUID();
    final AtomicInteger attempted = new AtomicInteger();
    final CountDownLatch stopped = new CountDownLatch(2);
    final QueryProjectionApplicationService projectionService =
        mock(QueryProjectionApplicationService.class);
    final QueryProjectionStore store = mock(QueryProjectionStore.class);
    doAnswer(
            ignored -> {
              if (attempted.incrementAndGet() == 1) {
                return null;
              }
              throw new QueryProjectionGapException("unverified matching.events offset");
            })
        .when(projectionService)
        .projectMatching(any(), any());

    try (var producer =
        new KafkaProducer<byte[], byte[]>(
            Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                ByteArraySerializer.class.getName()))) {
      for (int index = 0; index < 3; index++) {
        final String commandId = String.format(
            "0198a001-0000-7000-8000-%012x", index + 1);
        final byte[] key = MatchingEventIdentityV1.eventId(
            "2026-08-11-regular", 0, UUID.fromString(commandId), 0);
        producer.send(new ProducerRecord<>(TOPIC, 0, key, matchingPayload(commandId, index)))
            .get(10, TimeUnit.SECONDS);
      }
    }

    new ApplicationContextRunner()
        .withInitializer(
            context ->
                context.getBeanFactory()
                    .setConversionService(ApplicationConversionService.getSharedInstance()))
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(QueryProjectionConsumerConfiguration.class)
        .withBean(QueryProjectionApplicationService.class, () -> projectionService)
        .withBean(QueryProjectionStore.class, () -> store)
        .withBean(StopObserver.class, () -> new StopObserver(stopped))
        .withBean(Clock.class, () -> CLOCK)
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
            "simplematch.matching.topology-profile=STANDARD_15_150",
            "simplematch.query-service.matching-events.enabled=true",
            "simplematch.query-service.matching-events.consumer-group=" + group,
            "simplematch.query-service.account-lifecycle.enabled=false")
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              final var container =
                  context.getBean(KafkaListenerEndpointRegistry.class)
                      .getListenerContainer(QueryProjectionKafkaConsumer.MATCHING_LISTENER_ID);
              assertThat(container).isNotNull();
              await(() -> attempted.get() >= 2 && stopped.getCount() == 1
                  && !container.isRunning());
              assertThat(attempted).hasValue(2);
              verify(store)
                  .markRecoveryRequired(new QueryProjectionSource(TOPIC, 0, 1L, CLOCK.millis()));

              assertCommittedOffset(broker, group, 1L);

              // A fresh group assignment must replay the failed second record,
              // not silently resume at the later record already on the broker.
              container.start();
              await(() -> attempted.get() >= 3 && stopped.getCount() == 0
                  && !container.isRunning());
              assertThat(attempted).hasValue(3);
              verify(store, times(2))
                  .markRecoveryRequired(new QueryProjectionSource(TOPIC, 0, 1L, CLOCK.millis()));
              assertCommittedOffset(broker, group, 1L);
            });
  }

  private record StopObserver(CountDownLatch stopped)
      implements ApplicationListener<ConsumerStoppedEvent> {
    @Override
    public void onApplicationEvent(ConsumerStoppedEvent event) {
      stopped.countDown();
    }
  }

  private static void assertCommittedOffset(
      EmbeddedKafkaBroker broker, String group, long expected) {
    final TopicPartition partition = new TopicPartition(TOPIC, 0);
    try (var inspector =
        new KafkaConsumer<byte[], byte[]>(
            Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.GROUP_ID_CONFIG, group,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ByteArrayDeserializer.class.getName()))) {
      final var committed = inspector.committed(Set.of(partition)).get(partition);
      assertThat(committed).isNotNull();
      assertThat(committed.offset()).isEqualTo(expected);
    }
  }

  private static void await(BooleanSupplier condition) {
    final long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      try {
        Thread.sleep(50);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError(
            "Test thread was interrupted while waiting for the Matching consumer to fail",
            interrupted);
      }
    }
    assertThat(condition.getAsBoolean()).isTrue();
  }

  private static byte[] matchingPayload(String commandId, long sourceOffset) {
    return MatchingEvent.newBuilder()
        .setSchemaVersion(1)
        .setIdentityVersion(1)
        .setEventId(ByteString.copyFrom(
            MatchingEventIdentityV1.eventId(
                "2026-08-11-regular", 0, UUID.fromString(commandId), 0)))
        .setTradingSessionId("2026-08-11-regular")
        .setPartitionId(0)
        .setSourceCommandId(commandId)
        .setSourceInputOffset(sourceOffset)
        .setOutputIndex(0)
        .setArtifactIdentity(ArtifactIdentity.newBuilder()
            .setTradingDay("2026-08-11")
            .setContentSha256(
                "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943"))
        .setRoutingAlgorithmVersion("stable-least-loaded-v1")
        .setEventType(MatchingEventType.MATCHING_EVENT_TYPE_ORDER_RESTED)
        .setOrderRested(OrderRested.newBuilder()
            .setOrderId("0198a001-0000-7000-8000-000000000011")
            .setAccountId("0198a001-0000-7000-8000-0000000000aa")
            .setInstrument(VenueInstrument.newBuilder()
                .setVenueMic("XTAI").setSymbol("2330"))
            .setSide(Side.SIDE_BUY)
            .setLeavesQuantityShares(100)
            .setRestingPriceUnits(1_000_000))
        .build()
        .toByteArray();
  }
}
