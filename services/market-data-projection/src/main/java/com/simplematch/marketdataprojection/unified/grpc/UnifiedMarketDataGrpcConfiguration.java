package com.simplematch.marketdataprojection.unified.grpc;

import com.simplematch.config.GrpcProperties;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdatastreamer.stream.MarketDataGrpcService;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotBroadcaster;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotPublisher;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Composes the existing bounded snapshot transport with the Unified service's committed view. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
    name = "simplematch.market-data-projection.unified.enabled",
    havingValue = "true")
@EnableConfigurationProperties(UnifiedMarketDataGrpcProperties.class)
public class UnifiedMarketDataGrpcConfiguration {
  /**
   * Supplies the public {@link MarketDataSnapshotPublisher} to the source listener and registers
   * subscribers before reading the latest committed PostgreSQL snapshots.
   */
  @Bean(destroyMethod = "close")
  MarketDataSnapshotBroadcaster unifiedMarketDataSnapshotPublisher(
      JdbcUnifiedMarketDataProjectionStore store, UnifiedMarketDataGrpcProperties properties) {
    return new MarketDataSnapshotBroadcaster(
        properties.subscriberQueueCapacity(), properties.maximumSubscribers(),
        store::latestSnapshots);
  }

  /** Keeps the existing protobuf subscription and gRPC cancellation contract unchanged. */
  @Bean
  MarketDataGrpcService unifiedMarketDataGrpcService(
      MarketDataSnapshotBroadcaster unifiedMarketDataSnapshotPublisher) {
    return new MarketDataGrpcService(unifiedMarketDataSnapshotPublisher);
  }

  /** Exposes the independent Local public endpoint with the platform TLS policy. */
  @Bean
  UnifiedMarketDataGrpcServer unifiedMarketDataGrpcServer(
      UnifiedMarketDataGrpcProperties properties,
      GrpcProperties grpcProperties,
      MarketDataGrpcService unifiedMarketDataGrpcService) {
    return new UnifiedMarketDataGrpcServer(
        properties.port(), grpcProperties, unifiedMarketDataGrpcService);
  }
}
