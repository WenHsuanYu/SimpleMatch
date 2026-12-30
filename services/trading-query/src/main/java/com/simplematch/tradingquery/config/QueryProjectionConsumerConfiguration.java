package com.simplematch.tradingquery.config;

import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.tradingquery.kafka.KafkaProjectionConsumer;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import com.simplematch.tradingquery.store.ProjectionStore;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;

/** Wires the two independent asynchronous query consumers. */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableConfigurationProperties({
  TradingQueryProperties.class,
  TradingQueryMatchingTopologyProperties.class
})
public class QueryProjectionConsumerConfiguration {
  /** Creates the two independent query consumer groups. */
  @Bean
  KafkaProjectionConsumer queryProjectionKafkaConsumer(
      ProjectionApplicationService projectionService,
      ProjectionStore projectionStore,
      Clock queryServiceClock,
      @Qualifier("queryMatchingReadCursor") KafkaMatchingReadCursor cursor) {
    return new KafkaProjectionConsumer(
        projectionService, projectionStore, queryServiceClock, cursor);
  }

  /** Keeps Matching read authority out of the Account listener configuration. */
  @Bean(defaultCandidate = false)
  KafkaMatchingReadCursor queryMatchingReadCursor(
      KafkaProperties kafkaProperties,
      ProjectionApplicationService projectionService,
      TradingQueryProperties properties,
      TradingQueryMatchingTopologyProperties topology) {
    return new KafkaMatchingReadCursor(
        KafkaConfigBuilder.of(kafkaProperties).admin().build(),
        new KafkaMatchingReadCursor.SourceTopic(
            properties.matchingEvents().topic(), topology.topologyProfile().partitionCount()),
        projectionService::pinAndLoadMatchingPartitions,
        properties.matchingEvents().cursorVerificationTimeout());
  }

  /** Stops only the Matching listener on any unverified event instead of skipping it. */
  @Bean("queryMatchingKafkaListenerContainerFactory")
  ConcurrentKafkaListenerContainerFactory<Object, Object> matchingListenerContainerFactory(
      ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
      ConsumerFactory<Object, Object> consumerFactory,
      @Qualifier("queryMatchingReadCursor") KafkaMatchingReadCursor cursor) {
    final ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
        new ConcurrentKafkaListenerContainerFactory<>();
    configurer.configure(factory, consumerFactory);
    cursor.configure(factory);
    return factory;
  }

  /** Stops Account consumption on an invalid fact without recovering past the failed offset. */
  @Bean("queryAccountKafkaListenerContainerFactory")
  ConcurrentKafkaListenerContainerFactory<Object, Object> accountListenerContainerFactory(
      ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
      ConsumerFactory<Object, Object> consumerFactory) {
    final ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
        new ConcurrentKafkaListenerContainerFactory<>();
    configurer.configure(factory, consumerFactory);
    factory.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
    return factory;
  }
}
