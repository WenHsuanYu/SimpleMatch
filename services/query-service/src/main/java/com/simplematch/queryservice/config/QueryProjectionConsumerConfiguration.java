package com.simplematch.queryservice.config;

import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.queryservice.kafka.QueryProjectionKafkaConsumer;
import com.simplematch.queryservice.runtime.QueryProjectionApplicationService;
import com.simplematch.queryservice.runtime.QueryProjectionConsumerControl;
import com.simplematch.queryservice.store.QueryProjectionStore;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.MessageListenerContainer;

/** Wires the two asynchronous query consumers and their shared rebuild lifecycle. */
@Configuration(proxyBeanMethods = false)
@EnableKafka
public class QueryProjectionConsumerConfiguration {
  /** Creates the two independent query consumer groups. */
  @Bean
  QueryProjectionKafkaConsumer queryProjectionKafkaConsumer(
      QueryProjectionApplicationService projectionService,
      QueryProjectionStore projectionStore,
      Clock queryServiceClock,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile topologyProfile,
      @Qualifier("queryMatchingReadCursor") KafkaMatchingReadCursor cursor) {
    return new QueryProjectionKafkaConsumer(
        projectionService, projectionStore, queryServiceClock, topologyProfile, cursor);
  }

  /** Keeps Matching read authority out of Boot's default Account listener configuration. */
  @Bean(defaultCandidate = false)
  KafkaMatchingReadCursor queryMatchingReadCursor(
      KafkaProperties kafkaProperties, QueryProjectionApplicationService projectionService,
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile topologyProfile) {
    return new KafkaMatchingReadCursor(kafkaProperties.buildAdminProperties(),
        "matching.events", topologyProfile.partitionCount(), projectionService::pinMatching);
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

  /** Stops both named non-critical listeners before an operator resets query state. */
  @Bean
  QueryProjectionConsumerControl queryProjectionConsumerControl(
      KafkaListenerEndpointRegistry listenerRegistry) {
    return () -> {
      final MessageListenerContainer matching =
          requireListener(listenerRegistry, QueryProjectionKafkaConsumer.MATCHING_LISTENER_ID);
      final MessageListenerContainer account =
          requireListener(listenerRegistry, QueryProjectionKafkaConsumer.ACCOUNT_LISTENER_ID);
      matching.stop();
      account.stop();
    };
  }

  private MessageListenerContainer requireListener(
      KafkaListenerEndpointRegistry listenerRegistry, String listenerId) {
    final MessageListenerContainer container = listenerRegistry.getListenerContainer(listenerId);
    if (container == null) {
      throw new IllegalStateException("Query Kafka listener is not registered: " + listenerId);
    }
    return container;
  }
}
