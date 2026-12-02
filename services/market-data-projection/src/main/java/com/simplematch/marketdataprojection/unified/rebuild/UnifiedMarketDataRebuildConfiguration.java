package com.simplematch.marketdataprojection.unified.rebuild;

import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdataprojection.unified.grpc.UnifiedMarketDataGrpcServer;
import com.simplematch.marketdataprojection.unified.kafka.UnifiedRawKafkaConsumers;
import com.simplematch.marketdataprojection.unified.source.UnifiedSourceBoundaryVerifier;
import com.simplematch.marketdataprojection.unified.source.VerifiedUnifiedSourceBoundary;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotBroadcaster;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Installs an operator-only rebuild seam exclusively in the Local Unified runtime. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
    name = {
        "simplematch.market-data-projection.unified.enabled",
        "simplematch.market-data-projection.rebuild.http-enabled"
    },
    havingValue = "true")
public class UnifiedMarketDataRebuildConfiguration {
  /** Fences the live Unified source and retires public transport of the current generation. */
  @Bean
  UnifiedMarketDataRebuildQuiescence unifiedMarketDataRebuildQuiescence(
      KafkaListenerEndpointRegistry registry,
      MarketDataSnapshotBroadcaster broadcaster,
      UnifiedMarketDataGrpcServer grpcServer) {
    return new UnifiedMarketDataRebuildQuiescence(registry, broadcaster, grpcServer);
  }

  /** Requires fresh isolated Kafka evidence after writer quiescence. */
  @Bean
  UnifiedMarketDataRebuildSourceProof unifiedMarketDataRebuildSourceProof(
      UnifiedRawKafkaConsumers rawSourceConsumers,
      VerifiedUnifiedSourceBoundary pinned) {
    return new UnifiedMarketDataRebuildSourceProof(
        rawSourceConsumers.factory(), new UnifiedSourceBoundaryVerifier(), pinned);
  }

  /** Owns the narrowly scoped PostgreSQL transaction after all external prerequisites pass. */
  @Bean
  UnifiedMarketDataRebuildService unifiedMarketDataRebuildService(
      UnifiedMarketDataRebuildQuiescence quiescence,
      UnifiedMarketDataRebuildSourceProof sourceProof,
      JdbcUnifiedMarketDataProjectionStore store,
      @Qualifier("marketDataProjectionTransactionManager")
          PlatformTransactionManager transactionManager,
      Clock marketDataProjectionClock) {
    return new UnifiedMarketDataRebuildService(
        quiescence, sourceProof, store, new TransactionTemplate(transactionManager),
        marketDataProjectionClock);
  }
}
