package com.simplematch.marketdataprojection.unified.kafka;

import com.simplematch.marketdataprojection.runtime.MarketDataProjectionHandler;
import com.simplematch.marketdataprojection.runtime.UnifiedMarketDataProjectionService;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdataprojection.unified.source.UnifiedRetainedEventHistoryVerifier;
import com.simplematch.marketdataprojection.unified.source.VerifiedUnifiedSourceBoundary;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotPublisher;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Clock;
import java.util.Map;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.FixedBackOff;

/** Activates a fail-closed source consumer only for the approved Local Unified runtime. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
    name = "simplematch.market-data-projection.unified.enabled",
    havingValue = "true")
public class UnifiedMarketDataKafkaConfiguration {
  private static final long RETRY_INTERVAL_MILLIS = 1000L;

  /** Retains Boot broker and security settings but uses the raw Kafka transport types. */
  @Bean
  UnifiedRawKafkaConsumers unifiedRawKafkaConsumers(
      ConsumerFactory<Object, Object> applicationConsumerFactory) {
    return new UnifiedRawKafkaConsumers(applicationConsumerFactory);
  }

  /** Creates the source-backed PG projection without a second-topic CDC outbox. */
  @Bean
  JdbcUnifiedMarketDataProjectionStore unifiedMarketDataStore(
      JdbcTemplate marketDataProjectionJdbcTemplate) {
    return new JdbcUnifiedMarketDataProjectionStore(marketDataProjectionJdbcTemplate);
  }

  /** Commits the complete projection transaction before any source Kafka acknowledgment. */
  @Bean
  MarketDataProjectionHandler unifiedMarketDataProjectionHandler(
      JdbcUnifiedMarketDataProjectionStore unifiedMarketDataStore,
      @Qualifier("marketDataProjectionTransactionManager")
          PlatformTransactionManager transactionManager,
      Clock marketDataProjectionClock) {
    return new UnifiedMarketDataProjectionService(
        unifiedMarketDataStore, new TransactionTemplate(transactionManager),
        marketDataProjectionClock);
  }

  /** Prevents any failed/unproven source record from being recovered as a committed offset. */
  @Bean("unifiedMarketDataKafkaListenerContainerFactory")
  ConcurrentKafkaListenerContainerFactory<Object, Object> unifiedMarketDataListenerFactory(
      ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
      UnifiedRawKafkaConsumers rawSourceConsumers,
      UnifiedSourcePartitionAssignment assignment) {
    final ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
        new ConcurrentKafkaListenerContainerFactory<>();
    configurer.configure(factory, rawSourceConsumers.factory());
    // No group-offset commit may occur merely because Kafka assigned an empty group.
    factory.getContainerProperties().setAssignmentCommitOption(
        ContainerProperties.AssignmentCommitOption.NEVER);
    factory.getContainerProperties().setConsumerRebalanceListener(assignment);
    factory.setConcurrency(1);
    final DefaultErrorHandler errors =
        new DefaultErrorHandler(
            (record, failure) -> {
              throw new IllegalStateException(
                  "The Kafka listener cannot mark a failed source record as recovered", failure);
            },
            new FixedBackOff(
                RETRY_INTERVAL_MILLIS, FixedBackOff.UNLIMITED_ATTEMPTS));
    errors.setClassifications(Map.of(), true);
    errors.setAckAfterHandle(false);
    factory.setCommonErrorHandler(errors);
    return factory;
  }

  /** Rejects a PG checkpoint beyond the actual broker end before any source seek or ACK. */
  @Bean
  UnifiedSourcePartitionAssignment unifiedSourcePartitionAssignment(
      JdbcUnifiedMarketDataProjectionStore store,
      UnifiedRawKafkaConsumers rawSourceConsumers,
      VerifiedUnifiedSourceBoundary pinned,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile topology) {
    return new UnifiedSourcePartitionAssignment(topology, store::nextSourceOffset, () -> {
      try (var proof = rawSourceConsumers.factory()
          .createConsumer("unified-rebalance-source-history")) {
        new UnifiedRetainedEventHistoryVerifier().verify(proof, pinned, store::sourceCheckpoint);
      }
    });
  }

  /** Attaches validated Matching records to the durable PG transaction and bounded gRPC fan-out. */
  @Bean
  UnifiedMarketDataConsumer unifiedMarketDataConsumer(
      MarketDataProjectionHandler unifiedMarketDataProjectionHandler,
      MarketDataSnapshotPublisher unifiedMarketDataPublisher,
      VerifiedUnifiedSourceBoundary verifiedUnifiedSourceBoundary,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile topology) {
    if (topology != MatchingTopologyProfile.LOCAL_5_400) {
      throw new IllegalStateException("Unified Market Data is permitted only for Local 5/400");
    }
    return new UnifiedMarketDataConsumer(
        unifiedMarketDataProjectionHandler, unifiedMarketDataPublisher, topology,
        verifiedUnifiedSourceBoundary);
  }
}
