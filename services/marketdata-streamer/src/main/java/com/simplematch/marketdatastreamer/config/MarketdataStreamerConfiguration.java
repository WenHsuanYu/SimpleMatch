package com.simplematch.marketdatastreamer.config;

import com.simplematch.config.SimpleMatchDataSourceSettings;
import com.simplematch.marketdatastreamer.stream.MarketDataGrpcService;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotAcceptanceService;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotBroadcaster;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotKafkaConsumer;
import java.util.Map;
import javax.sql.DataSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/** Wires the non-critical snapshot consumer and public stream adapters. */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableConfigurationProperties(MarketdataStreamerProperties.class)
public class MarketdataStreamerConfiguration {
  private static final long STORAGE_RETRY_INTERVAL_MS = 1000L;

  /** Supplies the isolated owner schema and bounded pool policy to the shared adapter. */
  @Bean
  SimpleMatchDataSourceSettings marketdataStreamerDataSourceSettings() {
    return new SimpleMatchDataSourceSettings(
        "marketdata_streamer", 4, "marketdata-streamer-hikari");
  }

  /** Creates the transaction-owning acceptance service over the managed DataSource. */
  @Bean
  MarketDataSnapshotAcceptanceService marketDataSnapshotAcceptanceService(DataSource dataSource) {
    return new MarketDataSnapshotAcceptanceService(dataSource);
  }

  /** Retries unaccepted records without recovery or an offset advance on listener failure. */
  @Bean("marketDataSnapshotKafkaListenerContainerFactory")
  ConcurrentKafkaListenerContainerFactory<Object, Object> marketDataSnapshotListenerFactory(
      ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
      ConsumerFactory<Object, Object> consumerFactory) {
    final ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
        new ConcurrentKafkaListenerContainerFactory<>();
    configurer.configure(factory, consumerFactory);
    factory.setConcurrency(1);
    final DefaultErrorHandler errorHandler =
        new DefaultErrorHandler(
            (record, failure) -> {
              throw new IllegalStateException(
                  "Unaccepted market-data record cannot be recovered", failure);
            },
            new FixedBackOff(STORAGE_RETRY_INTERVAL_MS, FixedBackOff.UNLIMITED_ATTEMPTS));
    errorHandler.setClassifications(Map.of(), true);
    errorHandler.setAckAfterHandle(false);
    factory.setCommonErrorHandler(errorHandler);
    return factory;
  }

  /** Creates the bounded fan-out seam shared by Kafka and gRPC adapters. */
  @Bean(destroyMethod = "close")
  MarketDataSnapshotBroadcaster marketDataSnapshotBroadcaster(
      MarketdataStreamerProperties properties, MarketDataSnapshotAcceptanceService acceptance) {
    return new MarketDataSnapshotBroadcaster(
        properties.subscriberQueueCapacity(), properties.maximumSubscribers(),
        acceptance::latestSnapshots);
  }

  /** Creates the Kafka consumer that feeds public snapshots. */
  @Bean
  MarketDataSnapshotKafkaConsumer marketDataSnapshotKafkaConsumer(
      MarketDataSnapshotBroadcaster broadcaster, MarketDataSnapshotAcceptanceService acceptance) {
    return new MarketDataSnapshotKafkaConsumer(broadcaster, acceptance);
  }

  /** Creates the transport adapter for public snapshot subscriptions. */
  @Bean
  MarketDataGrpcService marketDataGrpcService(MarketDataSnapshotBroadcaster broadcaster) {
    return new MarketDataGrpcService(broadcaster);
  }
}
