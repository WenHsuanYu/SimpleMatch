package com.simplematch.accountservice.config;

import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.matching.KafkaMatchingEventConsumer;
import com.simplematch.accountservice.matching.MatchingEventHandler;
import com.simplematch.accountservice.matching.MatchingEventStatus;
import com.simplematch.accountservice.matching.MatchingEventsHealthIndicator;
import com.simplematch.accountservice.store.JdbcMatchingEventInbox;
import com.simplematch.accountservice.store.JdbcMatchingEventQuarantineStore;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.QuarantineStore;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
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
@EnableConfigurationProperties({
  MatchingEventConsumerProperties.class,
  AccountMatchingTopologyProperties.class,
  AccountServiceProperties.class
})
public class AccountFinalMatchingEventConsumerConfiguration {
  private static final String CONSUMER_NAME =
      MatchingEventConsumerProperties.DEFAULT_CONSUMER_GROUP;

  private final AccountAuthorityReader authorityReader;
  private final AccountServiceProperties accountProperties;

  /** Creates consumer wiring bound to account readiness verification and configured day. */
  public AccountFinalMatchingEventConsumerConfiguration(
      AccountAuthorityReader authorityReader,
      AccountServiceProperties accountProperties) {
    this.authorityReader = authorityReader;
    this.accountProperties = accountProperties;
  }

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
      MatchingEventConsumerProperties properties,
      JdbcMatchingEventInbox inbox,
      AccountMatchingTopologyProperties topologyProperties) {
    return new KafkaMatchingReadCursor(
        KafkaConfigBuilder.of(kafkaProperties).admin().build(),
        new KafkaMatchingReadCursor.SourceTopic(
            properties.topic(), topologyProperties.topologyProfile().partitionCount()),
        inbox::pinAndLoadPartitions);
  }

  /** Creates durable raw-byte quarantine storage for Account's final Matching Event consumer. */
  @Bean("accountFinalMatchingEventQuarantineStore")
  QuarantineStore accountFinalMatchingEventQuarantineStore(JdbcTemplate jdbcTemplate) {
    return new JdbcMatchingEventQuarantineStore(jdbcTemplate);
  }

  /** Creates the in-place retry and quarantine controller for final Matching Events. */
  @Bean("accountFinalMatchingEventDeliveryController")
  CriticalDeliveryController accountFinalMatchingEventDeliveryController(
      MatchingEventConsumerProperties properties,
      Clock accountServiceClock,
      @Qualifier("accountFinalMatchingEventQuarantineStore") QuarantineStore quarantineStore,
      ObjectProvider<MeterRegistry> meterRegistryProvider) {
    final MeterRegistry meterRegistry =
        meterRegistryProvider.getIfAvailable(CompositeMeterRegistry::new);
    return new CriticalDeliveryController(
        new CriticalDeliveryController.RetryPolicy(
            CONSUMER_NAME,
            properties.maximumAttempts(),
            properties.recoveryInstructions()),
        accountServiceClock,
        quarantineStore,
        meterRegistry);
  }

  /** Creates Account readiness state from durable progress and unresolved quarantine state. */
  @Bean
  @DependsOnDatabaseInitialization
  MatchingEventStatus accountFinalMatchingEventStatus(
      JdbcMatchingEventInbox inbox,
      Clock accountServiceClock,
      MatchingEventConsumerProperties properties,
      @Qualifier("accountFinalMatchingEventDeliveryController")
          CriticalDeliveryController deliveryController) {
    final MatchingEventStatus status =
        new MatchingEventStatus(accountServiceClock);
    if (properties.enabled()) {
      inbox.loadLastProcessedOffsets().forEach(status::recordCommitted);
      final List<DeliveryPosition> openPositions = deliveryController.restoreOpenQuarantines();
      openPositions.stream().findFirst().ifPresent(status::recordQuarantined);
    }
    return status;
  }

  /** Creates the durable Account quarantine and account-safety observation used by Gateway OPEN. */
  @Bean
  CriticalConsumerOperationalStatusProvider accountCriticalConsumerOperationalStatusProvider(
      @Qualifier("accountFinalMatchingEventDeliveryController")
          CriticalDeliveryController deliveryController,
      KafkaMatchingReadCursor cursor,
      KafkaListenerEndpointRegistry registry,
      MatchingEventConsumerProperties properties) {
    return deliveryController.operationalStatusProvider(
        () -> {
          final var container = registry.getListenerContainer(
              KafkaMatchingEventConsumer.MATCHING_LISTENER_ID);
          if (!properties.enabled() || container == null || !container.isRunning()) {
            return Optional.empty();
          }
          if (authorityReader.hasUnsafeAccountState(accountProperties.tradingDay())) {
            return Optional.empty();
          }
          return cursor.verifiedProgress();
        });
  }

  /** Creates Account's public critical final-event consumer boundary. */
  @Bean
  KafkaMatchingEventConsumer finalMatchingEventAccountConsumer(
      MatchingEventHandler handler,
      @Qualifier("accountFinalMatchingEventDeliveryController")
          CriticalDeliveryController deliveryController,
      MatchingEventStatus status,
      KafkaMatchingReadCursor cursor) {
    return new KafkaMatchingEventConsumer(handler, deliveryController, status, cursor);
  }

  /** Exposes final Matching Event critical-consumer readiness via actuator health. */
  @Bean("accountFinalMatchingEventsReadyHealthIndicator")
  MatchingEventsHealthIndicator accountFinalMatchingEventsReadyHealthIndicator(
      MatchingEventStatus status, CriticalConsumerOperationalStatusProvider provider,
      MatchingEventConsumerProperties properties) {
    return new MatchingEventsHealthIndicator(status, provider, properties.enabled());
  }
}
