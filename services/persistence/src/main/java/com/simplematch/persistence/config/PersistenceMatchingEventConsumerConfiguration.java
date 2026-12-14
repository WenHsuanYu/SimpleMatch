package com.simplematch.persistence.config;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryMetrics;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.MicrometerDeliveryMetrics;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.persistence.kafka.JdbcPersistenceQuarantineStore;
import com.simplematch.persistence.kafka.PersistenceMatchingEventConsumer;
import com.simplematch.persistence.kafka.PersistenceMatchingEventConsumerProperties;
import com.simplematch.persistence.kafka.PersistenceMatchingEventStatus;
import com.simplematch.persistence.kafka.PersistenceMatchingEventsHealthIndicator;
import com.simplematch.persistence.matching.MatchingEventPersistenceHandler;
import com.simplematch.persistence.store.JdbcMatchingEventStore;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;

/** Wires Persistence's critical final-Matching-event delivery boundary. */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableConfigurationProperties(PersistenceMatchingEventConsumerProperties.class)
public class PersistenceMatchingEventConsumerConfiguration {
  private static final String CONSUMER_NAME = "persistence-matching-events";

  /** Restricts only the Persistence Matching listener to its verified Kafka source cursor. */
  @Bean("persistenceMatchingKafkaListenerContainerFactory")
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
  KafkaMatchingReadCursor persistenceMatchingReadCursor(
      KafkaProperties kafkaProperties,
      PersistenceMatchingEventConsumerProperties properties,
      JdbcMatchingEventStore store,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile profile) {
    return new KafkaMatchingReadCursor(
        kafkaProperties.buildAdminProperties(),
        properties.topic(), profile.partitionCount(), store::pinAndLoad);
  }

  /** Creates durable raw-byte quarantine storage for Persistence's critical consumer. */
  @Bean
  QuarantineStore persistenceMatchingEventQuarantineStore(JdbcTemplate jdbcTemplate) {
    return new JdbcPersistenceQuarantineStore(jdbcTemplate);
  }

  /** Creates the strict same-offset retry and quarantine policy. */
  @Bean
  CriticalDeliveryController persistenceMatchingEventDeliveryController(
      PersistenceMatchingEventConsumerProperties properties,
      Clock persistenceClock,
      QuarantineStore persistenceMatchingEventQuarantineStore,
      ObjectProvider<MeterRegistry> meterRegistryProvider) {
    final MeterRegistry meterRegistry = meterRegistryProvider.getIfAvailable();
    final DeliveryMetrics metrics =
        meterRegistry == null
            ? DeliveryMetrics.noop()
            : new MicrometerDeliveryMetrics(meterRegistry);
    return new CriticalDeliveryController(
        CONSUMER_NAME,
        properties.maximumAttempts(),
        properties.recoveryInstructions(),
        persistenceClock,
        persistenceMatchingEventQuarantineStore,
        metrics);
  }

  /** Creates Persistence readiness state from durable progress and unresolved quarantine state. */
  @Bean
  @DependsOnDatabaseInitialization
  PersistenceMatchingEventStatus persistenceMatchingEventStatus(
      JdbcMatchingEventStore store,
      Clock persistenceClock,
      PersistenceMatchingEventConsumerProperties properties,
      QuarantineStore persistenceMatchingEventQuarantineStore,
      CriticalDeliveryController persistenceMatchingEventDeliveryController) {
    final PersistenceMatchingEventStatus status =
        new PersistenceMatchingEventStatus(persistenceClock);
    if (properties.enabled()) {
      store.loadLastProcessedOffsets().forEach(status::recordCommitted);
      final List<DeliveryPosition> openPositions =
          persistenceMatchingEventQuarantineStore.loadOpenPositions(CONSUMER_NAME);
      persistenceMatchingEventDeliveryController.restoreQuarantines(openPositions);
      openPositions.stream().findFirst().ifPresent(status::recordQuarantined);
    }
    return status;
  }

  /** Creates the durable Persistence quarantine observation used by Gateway admission. */
  @Bean
  CriticalConsumerOperationalStatusProvider persistenceCriticalConsumerOperationalStatusProvider(
      Clock persistenceClock, QuarantineStore persistenceMatchingEventQuarantineStore,
      KafkaMatchingReadCursor cursor, KafkaListenerEndpointRegistry registry,
      PersistenceMatchingEventConsumerProperties properties) {
    return new CriticalConsumerOperationalStatusProvider(
        CONSUMER_NAME, persistenceMatchingEventQuarantineStore, persistenceClock,
        () -> {
          final var container = registry.getListenerContainer(
              PersistenceMatchingEventConsumer.MATCHING_LISTENER_ID);
          return properties.enabled() && container != null && container.isRunning()
              ? cursor.verifiedProgress() : Optional.empty();
        });
  }

  /** Creates the public final-event consumer boundary. */
  @Bean
  PersistenceMatchingEventConsumer persistenceMatchingEventConsumer(
      MatchingEventPersistenceHandler persistenceHandler,
      CriticalDeliveryController persistenceMatchingEventDeliveryController,
      PersistenceMatchingEventStatus persistenceMatchingEventStatus,
      KafkaMatchingReadCursor cursor,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile topologyProfile) {
    return new PersistenceMatchingEventConsumer(
        persistenceHandler,
        persistenceMatchingEventDeliveryController,
        persistenceMatchingEventStatus,
        topologyProfile, cursor);
  }

  /** Exposes final-event consumer readiness to the standard actuator health endpoint. */
  @Bean("persistenceMatchingEventsReadyHealthIndicator")
  PersistenceMatchingEventsHealthIndicator persistenceMatchingEventsReadyHealthIndicator(
      PersistenceMatchingEventStatus status, CriticalConsumerOperationalStatusProvider provider,
      PersistenceMatchingEventConsumerProperties properties) {
    return new PersistenceMatchingEventsHealthIndicator(status, provider, properties.enabled());
  }
}
