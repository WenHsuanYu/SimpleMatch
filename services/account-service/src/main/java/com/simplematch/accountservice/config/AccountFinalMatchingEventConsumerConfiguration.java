package com.simplematch.accountservice.config;

import com.simplematch.accountservice.matching.AccountFinalMatchingEventStatus;
import com.simplematch.accountservice.matching.AccountFinalMatchingEventsHealthIndicator;
import com.simplematch.accountservice.matching.FinalMatchingEventAccountConsumer;
import com.simplematch.accountservice.matching.FinalMatchingEventAccountHandler;
import com.simplematch.accountservice.store.JdbcAccountFinalMatchingEventQuarantineStore;
import com.simplematch.accountservice.store.JdbcFinalMatchingEventAccountInbox;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryMetrics;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.MicrometerDeliveryMetrics;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.marketreference.MatchingTopologyProfile;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;

/** Wires Account's raw-hash final Matching Event consumer. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(AccountFinalMatchingEventConsumerProperties.class)
public class AccountFinalMatchingEventConsumerConfiguration {
  private static final String CONSUMER_NAME = "account-final-matching-events";

  /** Constrains only the critical Matching listener to its verified durable source. */
  @Bean("accountMatchingKafkaListenerContainerFactory")
  ConcurrentKafkaListenerContainerFactory<Object, Object> matchingKafkaListenerFactory(
      ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
      ConsumerFactory<Object, Object> consumerFactory,
      KafkaMatchingReadCursor cursor) {
    final var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
    configurer.configure(factory, consumerFactory);
    cursor.configure(factory);
    return factory;
  }

  /** Constructs the required source authority for the Matching listener. */
  @Bean
  KafkaMatchingReadCursor accountMatchingReadCursor(
      KafkaProperties kafkaProperties,
      AccountFinalMatchingEventConsumerProperties properties,
      JdbcFinalMatchingEventAccountInbox inbox,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile topologyProfile) {
    return new KafkaMatchingReadCursor(
        kafkaProperties.buildAdminProperties(),
        properties.topic(), topologyProfile.partitionCount(), inbox::pinAndLoad);
  }

  /** Creates durable raw-byte quarantine storage for Account's final Matching Event consumer. */
  @Bean("accountFinalMatchingEventQuarantineStore")
  QuarantineStore accountFinalMatchingEventQuarantineStore(JdbcTemplate jdbcTemplate) {
    return new JdbcAccountFinalMatchingEventQuarantineStore(jdbcTemplate);
  }

  /** Creates the in-place retry and quarantine controller for final Matching Events. */
  @Bean("accountFinalMatchingEventDeliveryController")
  CriticalDeliveryController accountFinalMatchingEventDeliveryController(
      AccountFinalMatchingEventConsumerProperties properties,
      Clock accountServiceClock,
      @Qualifier("accountFinalMatchingEventQuarantineStore") QuarantineStore quarantineStore,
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
        accountServiceClock,
        quarantineStore,
        metrics);
  }

  /** Creates Account readiness state from durable progress and unresolved quarantine state. */
  @Bean
  @DependsOnDatabaseInitialization
  AccountFinalMatchingEventStatus accountFinalMatchingEventStatus(
      JdbcFinalMatchingEventAccountInbox inbox,
      Clock accountServiceClock,
      AccountFinalMatchingEventConsumerProperties properties,
      @Qualifier("accountFinalMatchingEventQuarantineStore") QuarantineStore quarantineStore,
      @Qualifier("accountFinalMatchingEventDeliveryController")
          CriticalDeliveryController deliveryController) {
    final AccountFinalMatchingEventStatus status =
        new AccountFinalMatchingEventStatus(accountServiceClock);
    if (properties.enabled()) {
      inbox.loadLastProcessedOffsets().forEach(status::recordCommitted);
      final List<DeliveryPosition> openPositions =
          quarantineStore.loadOpenPositions(CONSUMER_NAME);
      deliveryController.restoreQuarantines(openPositions);
      openPositions.stream().findFirst().ifPresent(status::recordQuarantined);
    }
    return status;
  }

  /** Creates the durable Account quarantine observation used by Gateway admission. */
  @Bean
  CriticalConsumerOperationalStatusProvider accountCriticalConsumerOperationalStatusProvider(
      Clock accountServiceClock,
      @Qualifier("accountFinalMatchingEventQuarantineStore") QuarantineStore quarantineStore,
      KafkaMatchingReadCursor cursor, KafkaListenerEndpointRegistry registry,
      AccountFinalMatchingEventConsumerProperties properties) {
    return new CriticalConsumerOperationalStatusProvider(
        CONSUMER_NAME, quarantineStore, accountServiceClock,
        () -> {
          final var container = registry.getListenerContainer(
              FinalMatchingEventAccountConsumer.MATCHING_LISTENER_ID);
          return properties.enabled() && container != null && container.isRunning()
              ? cursor.verifiedProgress() : Optional.empty();
        });
  }

  /** Creates Account's public critical final-event consumer boundary. */
  @Bean
  FinalMatchingEventAccountConsumer finalMatchingEventAccountConsumer(
      FinalMatchingEventAccountHandler handler,
      @Qualifier("accountFinalMatchingEventDeliveryController")
          CriticalDeliveryController deliveryController,
      AccountFinalMatchingEventStatus status,
      KafkaMatchingReadCursor cursor,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile topologyProfile) {
    return new FinalMatchingEventAccountConsumer(
        handler, deliveryController, status, topologyProfile, cursor);
  }

  /** Exposes final Matching Event critical-consumer readiness via actuator health. */
  @Bean("accountFinalMatchingEventsReadyHealthIndicator")
  AccountFinalMatchingEventsHealthIndicator accountFinalMatchingEventsReadyHealthIndicator(
      AccountFinalMatchingEventStatus status, CriticalConsumerOperationalStatusProvider provider,
      AccountFinalMatchingEventConsumerProperties properties) {
    return new AccountFinalMatchingEventsHealthIndicator(status, provider, properties.enabled());
  }
}
