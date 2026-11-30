package com.simplematch.riskservice.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;

/** Owns the fail-closed Kafka consumer policy for Risk CDC delivery observations. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(
    name = "simplematch.risk-service.cdc-delivery.enabled",
    havingValue = "true")
public class RiskCdcDeliveryListenerConfiguration {
  /** Stops the Risk observer on an uncorrelated event instead of skipping its Kafka offset. */
  @Bean("riskCdcDeliveryListenerContainerFactory")
  ConcurrentKafkaListenerContainerFactory<Object, Object> riskCdcDeliveryListenerContainerFactory(
      ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
      ConsumerFactory<Object, Object> consumerFactory) {
    final ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
        new ConcurrentKafkaListenerContainerFactory<>();
    configurer.configure(factory, consumerFactory);
    factory.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
    return factory;
  }
}
