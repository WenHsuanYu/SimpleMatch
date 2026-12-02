package com.simplematch.marketdataprojection.unified.source;

import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdataprojection.unified.kafka.UnifiedRawKafkaConsumers;
import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;

/** Requires complete retained Local initial history before the Unified source listener starts. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
    name = "simplematch.market-data-projection.unified.enabled",
    havingValue = "true")
public class UnifiedSourceBoundaryConfiguration {
  /** Produces a pinned source proof without touching the real source consumer's group offsets. */
  @Bean
  VerifiedUnifiedSourceBoundary verifiedUnifiedSourceBoundary(
      UnifiedRawKafkaConsumers rawSourceConsumers,
      JdbcUnifiedMarketDataProjectionStore store) {
    final ConsumerFactory<Object, Object> consumerFactory = rawSourceConsumers.factory();
    try (Consumer<Object, Object> commands =
            consumerFactory.createConsumer("unified-source-boundary-commands");
        Consumer<Object, Object> events =
            consumerFactory.createConsumer("unified-source-boundary-events")) {
      final VerifiedUnifiedSourceBoundary pinned =
          new UnifiedSourceBoundaryVerifier().verify(commands, events);
      // Topic beginningOffsets==0 alone cannot certify every retained event payload.
      // Scan the complete pinned five-partition history before opening the live reader.
      new UnifiedRetainedEventHistoryVerifier().verify(
          events, pinned, store::sourceCheckpoint);
      return pinned;
    }
  }
}
