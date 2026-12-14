package com.simplematch.quickfixgateway.config;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryMetrics;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.config.delivery.MicrometerDeliveryMetrics;
import com.simplematch.config.delivery.QuarantineStore;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.FinalFixDeliveryDispatcher;
import com.simplematch.quickfixgateway.fix.FinalFixExecutionReportMapper;
import com.simplematch.quickfixgateway.fix.FixSessionMessageSender;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.kafka.FinalMatchingEventFixConsumer;
import com.simplematch.quickfixgateway.kafka.JdbcQuickFixFinalMatchingEventQuarantineStore;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventFixDeliveryApplicationService;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventFixDeliveryHandler;
import com.simplematch.quickfixgateway.matching.FinalMatchingEventFixDeliveryPlanner;
import com.simplematch.quickfixgateway.matching.QuickFixFinalMatchingEventStatus;
import com.simplematch.quickfixgateway.matching.QuickFixFinalMatchingEventsHealthIndicator;
import com.simplematch.quickfixgateway.store.JdbcFinalFixDeliveryStore;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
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
import org.springframework.scheduling.annotation.EnableScheduling;

/** Wires the Gateway's critical final-event inbox, durable ledger, and at-least-once dispatcher. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties(QuickFixGatewayFinalMatchingEventConsumerProperties.class)
@ConditionalOnProperty(
    name = "simplematch.quickfix-gateway.data-plane-enabled",
    havingValue = "true",
    matchIfMissing = true)
public class QuickFixGatewayFinalMatchingEventConfiguration {
  private static final String CONSUMER_NAME = "quickfix-final-matching-events";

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
      QuickFixGatewayFinalMatchingEventConsumerProperties properties,
      JdbcFinalFixDeliveryStore store,
      MatchingTopologyProfile profile) {
    return new KafkaMatchingReadCursor(
        kafkaProperties.buildAdminProperties(),
        properties.topic(), profile.partitionCount(), store::pinAndLoad);
  }

  /** Creates the Gateway-owned final-event inbox and FIX delivery ledger adapter. */
  @Bean
  JdbcFinalFixDeliveryStore jdbcFinalFixDeliveryStore(JdbcTemplate jdbcTemplate) {
    return new JdbcFinalFixDeliveryStore(jdbcTemplate);
  }

  /** Creates final-event-to-FIX planning with strict owning-session validation. */
  @Bean
  FinalMatchingEventFixDeliveryPlanner finalMatchingEventFixDeliveryPlanner(
      OrderSessionRegistry orderSessionRegistry) {
    return new FinalMatchingEventFixDeliveryPlanner(orderSessionRegistry);
  }

  /** Creates the one-transaction final-event acceptance boundary. */
  @Bean
  FinalMatchingEventFixDeliveryHandler finalMatchingEventFixDeliveryHandler(
      JdbcFinalFixDeliveryStore store,
      FinalMatchingEventFixDeliveryPlanner planner,
      Clock quickFixGatewayClock) {
    return new FinalMatchingEventFixDeliveryApplicationService(
        store, planner, quickFixGatewayClock);
  }

  /** Creates exact raw-byte evidence storage for a blocked Gateway final-event partition. */
  @Bean
  QuarantineStore quickFixFinalMatchingEventQuarantineStore(JdbcTemplate jdbcTemplate) {
    return new JdbcQuickFixFinalMatchingEventQuarantineStore(jdbcTemplate);
  }

  /**
   * Creates strict retry, quarantine, and same-offset recovery policy for critical FIX delivery.
   */
  @Bean
  CriticalDeliveryController quickFixFinalMatchingEventDeliveryController(
      QuickFixGatewayFinalMatchingEventConsumerProperties properties,
      Clock quickFixGatewayClock,
      QuarantineStore quickFixFinalMatchingEventQuarantineStore,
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
        quickFixGatewayClock,
        quickFixFinalMatchingEventQuarantineStore,
        metrics);
  }

  /** Creates consumer status from durable progress and unresolved quarantine state. */
  @Bean
  @DependsOnDatabaseInitialization
  QuickFixFinalMatchingEventStatus quickFixFinalMatchingEventStatus(
      JdbcFinalFixDeliveryStore store,
      Clock quickFixGatewayClock,
      QuickFixGatewayFinalMatchingEventConsumerProperties properties,
      QuarantineStore quickFixFinalMatchingEventQuarantineStore,
      CriticalDeliveryController quickFixFinalMatchingEventDeliveryController) {
    final QuickFixFinalMatchingEventStatus status =
        new QuickFixFinalMatchingEventStatus(quickFixGatewayClock);
    if (properties.enabled()) {
      store.loadLastProcessedOffsets().forEach(status::recordCommitted);
      final List<DeliveryPosition> openPositions =
          quickFixFinalMatchingEventQuarantineStore.loadOpenPositions(CONSUMER_NAME);
      quickFixFinalMatchingEventDeliveryController.restoreQuarantines(openPositions);
      openPositions.stream().findFirst().ifPresent(status::recordQuarantined);
    }
    return status;
  }

  /** Creates the durable Gateway quarantine observation used by admission collection. */
  @Bean
  CriticalConsumerOperationalStatusProvider quickFixCriticalConsumerOperationalStatusProvider(
      Clock quickFixGatewayClock,
      @Qualifier("quickFixFinalMatchingEventQuarantineStore") QuarantineStore quarantineStore,
      KafkaMatchingReadCursor cursor, KafkaListenerEndpointRegistry registry,
      QuickFixGatewayFinalMatchingEventConsumerProperties properties) {
    return new CriticalConsumerOperationalStatusProvider(
        CONSUMER_NAME, quarantineStore, quickFixGatewayClock,
        () -> {
          final var container = registry.getListenerContainer(
              FinalMatchingEventFixConsumer.MATCHING_LISTENER_ID);
          return properties.enabled() && container != null && container.isRunning()
              ? cursor.verifiedProgress() : Optional.empty();
        });
  }

  /** Creates the manual-ack Kafka boundary for final Matching Event delivery. */
  @Bean
  FinalMatchingEventFixConsumer finalMatchingEventFixConsumer(
      FinalMatchingEventFixDeliveryHandler handler,
      CriticalDeliveryController quickFixFinalMatchingEventDeliveryController,
      QuickFixFinalMatchingEventStatus status,
      MatchingTopologyProfile profile,
      KafkaMatchingReadCursor cursor) {
    return new FinalMatchingEventFixConsumer(
        handler, quickFixFinalMatchingEventDeliveryController, status, profile, cursor);
  }

  /** Creates readiness based on an active source proof and durable quarantine. */
  @Bean("quickFixFinalMatchingEventsReadyHealthIndicator")
  QuickFixFinalMatchingEventsHealthIndicator quickFixFinalMatchingEventsReadyHealthIndicator(
      QuickFixFinalMatchingEventStatus status, CriticalConsumerOperationalStatusProvider provider,
      QuickFixGatewayFinalMatchingEventConsumerProperties properties) {
    return new QuickFixFinalMatchingEventsHealthIndicator(status, provider, properties.enabled());
  }

  /** Creates the serial at-least-once sender that can replay every still-pending report intent. */
  @Bean
  FinalFixDeliveryDispatcher finalFixDeliveryDispatcher(
      JdbcFinalFixDeliveryStore store,
      FixSessionMessageSender sender,
      OrderSessionRegistry orderSessionRegistry,
      QuickFixGatewayFinalMatchingEventConsumerProperties properties,
      Clock quickFixGatewayClock) {
    return new FinalFixDeliveryDispatcher(
        store,
        new FinalFixExecutionReportMapper(),
        sender,
        orderSessionRegistry,
        quickFixGatewayClock,
        properties.deliveryBatchSize());
  }
}
