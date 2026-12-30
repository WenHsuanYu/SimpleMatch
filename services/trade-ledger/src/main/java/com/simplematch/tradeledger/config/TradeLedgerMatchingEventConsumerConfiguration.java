package com.simplematch.tradeledger.config;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.tradeledger.kafka.JdbcMatchingEventQuarantineStore;
import com.simplematch.tradeledger.kafka.KafkaMatchingEventConsumer;
import com.simplematch.tradeledger.kafka.MatchingEventConsumerProperties;
import com.simplematch.tradeledger.kafka.MatchingEventStatus;
import com.simplematch.tradeledger.kafka.MatchingEventsHealthIndicator;
import com.simplematch.tradeledger.matching.MatchingEventPersistenceHandler;
import com.simplematch.tradeledger.store.JdbcMatchingEventStore;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;

/** Wires Trade Ledger's critical final-Matching-event delivery boundary. */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableConfigurationProperties({
  MatchingEventConsumerProperties.class,
  TradeLedgerMatchingTopologyProperties.class
})
public class TradeLedgerMatchingEventConsumerConfiguration {
  private static final String CONSUMER_NAME = "persistence-matching-events";

  /** Restricts only the Trade Ledger Matching listener to its verified Kafka source cursor. */
  @Bean("tradeLedgerMatchingKafkaListenerContainerFactory")
  ConcurrentKafkaListenerContainerFactory<Object, Object> matchingListenerFactory(
      ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
      ConsumerFactory<Object, Object> consumerFactory,
      KafkaMatchingReadCursor cursor) {
    final var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
    configurer.configure(factory, consumerFactory);
    cursor.configure(factory);
    return factory;
  }

  /** Uses topic-instance pin and durable PG checkpoint as source of restart authority. */
  @Bean
  KafkaMatchingReadCursor tradeLedgerMatchingReadCursor(
      KafkaProperties kafkaProperties,
      MatchingEventConsumerProperties properties,
      JdbcMatchingEventStore store,
      TradeLedgerMatchingTopologyProperties topology) {
    return new KafkaMatchingReadCursor(
        KafkaConfigBuilder.of(kafkaProperties).admin().build(),
        new KafkaMatchingReadCursor.SourceTopic(
            properties.topic(), topology.topologyProfile().partitionCount()),
        store::pinAndLoadPartitions,
        properties.cursorVerificationTimeout());
  }

  /** Creates durable raw-byte quarantine storage for Trade Ledger's critical consumer. */
  @Bean
  QuarantineStore tradeLedgerMatchingEventQuarantineStore(JdbcTemplate jdbcTemplate) {
    return new JdbcMatchingEventQuarantineStore(jdbcTemplate);
  }

  /** Creates the strict same-offset retry and quarantine policy. */
  @Bean
  CriticalDeliveryController tradeLedgerMatchingEventDeliveryController(
      MatchingEventConsumerProperties properties,
      Clock tradeLedgerClock,
      QuarantineStore tradeLedgerMatchingEventQuarantineStore,
      ObjectProvider<MeterRegistry> meterRegistryProvider) {
    final MeterRegistry meterRegistry =
        meterRegistryProvider.getIfAvailable(CompositeMeterRegistry::new);
    return new CriticalDeliveryController(
        new CriticalDeliveryController.RetryPolicy(
            CONSUMER_NAME,
            properties.maximumAttempts(),
            properties.recoveryInstructions()),
        tradeLedgerClock,
        tradeLedgerMatchingEventQuarantineStore,
        meterRegistry);
  }

  /** Creates Trade Ledger readiness state from durable progress and unresolved quarantine state. */
  @Bean
  @DependsOnDatabaseInitialization
  MatchingEventStatus tradeLedgerMatchingEventStatus(
      JdbcMatchingEventStore store,
      Clock tradeLedgerClock,
      MatchingEventConsumerProperties properties,
      CriticalDeliveryController tradeLedgerMatchingEventDeliveryController) {
    final MatchingEventStatus status =
        new MatchingEventStatus(tradeLedgerClock);
    if (properties.enabled()) {
      store.loadLastProcessedOffsets().forEach(status::recordCommitted);
      final List<DeliveryPosition> openPositions =
          tradeLedgerMatchingEventDeliveryController.restoreOpenQuarantines();
      openPositions.stream().findFirst().ifPresent(status::recordQuarantined);
    }
    return status;
  }

  /** Creates the durable Trade Ledger quarantine observation used by Gateway admission. */
  @Bean
  CriticalConsumerOperationalStatusProvider tradeLedgerCriticalConsumerOperationalStatusProvider(
      CriticalDeliveryController tradeLedgerMatchingEventDeliveryController,
      KafkaMatchingReadCursor cursor,
      KafkaListenerEndpointRegistry registry,
      MatchingEventConsumerProperties properties) {
    return tradeLedgerMatchingEventDeliveryController.operationalStatusProvider(
        () -> {
          final var container = registry.getListenerContainer(
              KafkaMatchingEventConsumer.MATCHING_LISTENER_ID);
          return properties.enabled() && container != null && container.isRunning()
              ? cursor.verifiedProgress() : Optional.empty();
        });
  }

  /** Creates the public final-event consumer boundary. */
  @Bean
  KafkaMatchingEventConsumer tradeLedgerMatchingEventConsumer(
      MatchingEventPersistenceHandler tradeLedgerHandler,
      CriticalDeliveryController tradeLedgerMatchingEventDeliveryController,
      MatchingEventStatus tradeLedgerMatchingEventStatus,
      KafkaMatchingReadCursor cursor) {
    return new KafkaMatchingEventConsumer(
        tradeLedgerHandler,
        tradeLedgerMatchingEventDeliveryController,
        tradeLedgerMatchingEventStatus,
        cursor);
  }

  /** Exposes final-event consumer readiness to the standard actuator health endpoint. */
  @Bean("tradeLedgerMatchingEventsReadyHealthIndicator")
  MatchingEventsHealthIndicator tradeLedgerMatchingEventsReadyHealthIndicator(
      MatchingEventStatus status, CriticalConsumerOperationalStatusProvider provider,
      MatchingEventConsumerProperties properties) {
    return new MatchingEventsHealthIndicator(status, provider, properties.enabled());
  }
}
