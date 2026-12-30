package com.simplematch.quickfixgateway.config;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.FixDeliveryDispatcher;
import com.simplematch.quickfixgateway.fix.FixSessionMessageSender;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.kafka.JdbcMatchingEventQuarantineStore;
import com.simplematch.quickfixgateway.kafka.KafkaMatchingEventConsumer;
import com.simplematch.quickfixgateway.matching.FixDeliveryPlanner;
import com.simplematch.quickfixgateway.matching.MatchingEventConsumerStatus;
import com.simplematch.quickfixgateway.matching.MatchingEventDeliveryHandler;
import com.simplematch.quickfixgateway.matching.MatchingEventDeliveryService;
import com.simplematch.quickfixgateway.matching.MatchingEventHealthIndicator;
import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.time.Clock;
import java.util.Optional;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;

/** Wires the Gateway's critical final-event inbox, durable ledger, and at-least-once dispatcher. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties(GatewayMatchingEventProperties.class)
@ConditionalOnProperty(
    name = "simplematch.quickfix-gateway.data-plane-enabled",
    havingValue = "true",
    matchIfMissing = true)
public class GatewayMatchingEventConfiguration {
  private static final String CONSUMER_NAME = "quickfix-final-matching-events";
  private final GatewayMatchingEventProperties properties;

  /** Creates final-event wiring bound to the Gateway's critical delivery policy. */
  public GatewayMatchingEventConfiguration(GatewayMatchingEventProperties properties) {
    this.properties = properties;
  }

  /** Constrains only the critical Matching listener to its verified durable source. */
  @Bean("quickFixMatchingKafkaListenerContainerFactory")
  ConcurrentKafkaListenerContainerFactory<Object, Object> matchingKafkaListenerFactory(
      ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
      ConsumerFactory<Object, Object> consumerFactory,
      KafkaMatchingReadCursor cursor) {
    final var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
    configurer.configure(factory, consumerFactory);
    cursor.configure(factory);
    return factory;
  }

  /** Creates the required source authority for the Gateway Matching listener. */
  @Bean
  KafkaMatchingReadCursor quickFixMatchingReadCursor(
      KafkaProperties kafkaProperties,
      JdbcFixDeliveryStore store,
      MatchingTopologyProfile profile) {
    return new KafkaMatchingReadCursor(
        KafkaConfigBuilder.of(kafkaProperties).admin().build(),
        new KafkaMatchingReadCursor.SourceTopic(properties.topic(), profile.partitionCount()),
        store::pinAndLoadPartitions);
  }

  /** Creates the Gateway-owned final-event inbox and FIX delivery ledger adapter. */
  @Bean
  JdbcFixDeliveryStore jdbcFinalFixDeliveryStore(
      JdbcTemplate jdbcTemplate, TransactionTemplate transactions,
      MatchingTopologyProfile profile) {
    return new JdbcFixDeliveryStore(jdbcTemplate, transactions, profile);
  }

  /** Creates final-event-to-FIX planning with strict owning-session validation. */
  @Bean
  FixDeliveryPlanner finalMatchingEventFixDeliveryPlanner(
      OrderSessionRegistry orderSessionRegistry) {
    return new FixDeliveryPlanner(orderSessionRegistry);
  }

  /** Creates the one-transaction final-event acceptance boundary. */
  @Bean
  MatchingEventDeliveryHandler finalMatchingEventFixDeliveryHandler(
      JdbcFixDeliveryStore store,
      FixDeliveryPlanner planner,
      Clock quickFixGatewayClock) {
    return new MatchingEventDeliveryService(
        store, planner, quickFixGatewayClock);
  }

  /** Creates exact raw-byte evidence storage for a blocked Gateway final-event partition. */
  @Bean
  QuarantineStore quickFixFinalMatchingEventQuarantineStore(JdbcClient jdbcClient) {
    return new JdbcMatchingEventQuarantineStore(jdbcClient);
  }

  @Bean
  CriticalDeliveryController quickFixFinalMatchingEventDeliveryController(
      Clock quickFixGatewayClock,
      QuarantineStore quickFixFinalMatchingEventQuarantineStore,
      ObjectProvider<MeterRegistry> meterRegistryProvider) {
    final MeterRegistry meterRegistry =
        meterRegistryProvider.getIfAvailable(CompositeMeterRegistry::new);
    return new CriticalDeliveryController(
        new CriticalDeliveryController.RetryPolicy(
            CONSUMER_NAME,
            properties.delivery().maximumAttempts(),
            properties.delivery().recoveryInstructions()),
        quickFixGatewayClock,
        quickFixFinalMatchingEventQuarantineStore,
        meterRegistry);
  }

  /** Creates consumer status from durable progress and unresolved quarantine state. */
  @Bean
  @DependsOnDatabaseInitialization
  MatchingEventConsumerStatus quickFixFinalMatchingEventStatus(
      JdbcFixDeliveryStore store,
      Clock quickFixGatewayClock,
      CriticalDeliveryController quickFixFinalMatchingEventDeliveryController) {
    final MatchingEventConsumerStatus status =
        new MatchingEventConsumerStatus(quickFixGatewayClock);
    if (properties.enabled()) {
      store.loadCommittedOffsets().forEach(status::recordCommitted);
      quickFixFinalMatchingEventDeliveryController
          .restoreOpenQuarantines()
          .stream()
          .findFirst()
          .ifPresent(status::recordQuarantined);
    }
    return status;
  }

  /** Creates the durable Gateway quarantine observation used by admission collection. */
  @Bean
  CriticalConsumerOperationalStatusProvider quickFixCriticalConsumerOperationalStatusProvider(
      CriticalDeliveryController quickFixFinalMatchingEventDeliveryController,
      KafkaMatchingReadCursor cursor,
      KafkaListenerEndpointRegistry registry) {
    return quickFixFinalMatchingEventDeliveryController.operationalStatusProvider(
        () -> {
          final var container = registry.getListenerContainer(
              KafkaMatchingEventConsumer.MATCHING_LISTENER_ID);
          return properties.enabled() && container != null && container.isRunning()
              ? cursor.verifiedProgress() : Optional.empty();
        });
  }

  /** Creates the manual-ack Kafka boundary for final Matching Event delivery. */
  @Bean
  KafkaMatchingEventConsumer finalMatchingEventFixConsumer(
      MatchingEventDeliveryHandler handler,
      CriticalDeliveryController quickFixFinalMatchingEventDeliveryController,
      MatchingEventConsumerStatus status,
      KafkaMatchingReadCursor cursor) {
    return new KafkaMatchingEventConsumer(
        handler, quickFixFinalMatchingEventDeliveryController, status, cursor);
  }

  /** Creates readiness based on an active source proof and durable quarantine. */
  @Bean("quickFixFinalMatchingEventsReadyHealthIndicator")
  MatchingEventHealthIndicator quickFixFinalMatchingEventsReadyHealthIndicator(
      MatchingEventConsumerStatus status, CriticalConsumerOperationalStatusProvider provider) {
    return new MatchingEventHealthIndicator(status, provider, properties.enabled());
  }

  /** Creates the serial at-least-once sender that can replay every still-pending report intent. */
  @Bean
  FixDeliveryDispatcher finalFixDeliveryDispatcher(
      JdbcFixDeliveryStore store,
      FixSessionMessageSender sender,
      OrderSessionRegistry orderSessionRegistry,
      Clock quickFixGatewayClock) {
    return FixDeliveryDispatcher.builder(store, sender, orderSessionRegistry)
        .clock(quickFixGatewayClock)
        .maximumBatchSize(properties.delivery().batchSize())
        .build();
  }
}
