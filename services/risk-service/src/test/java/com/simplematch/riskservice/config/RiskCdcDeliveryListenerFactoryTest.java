package com.simplematch.riskservice.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;

/** The production Risk CDC listener must never skip an uncorrelated Kafka delivery. */
class RiskCdcDeliveryListenerFactoryTest {
  @Test
  void enabledRiskObserverStopsOnUnverifiedRecordsAndPreservesManualAck() {
    new ApplicationContextRunner()
        .withInitializer(context -> context.getBeanFactory()
            .setConversionService(ApplicationConversionService.getSharedInstance()))
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(RiskCdcDeliveryListenerConfiguration.class)
        .withPropertyValues(
            "simplematch.risk-service.cdc-delivery.enabled=true",
            "spring.kafka.listener.ack-mode=manual_immediate")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var factory = context.getBean(
              "riskCdcDeliveryListenerContainerFactory",
              ConcurrentKafkaListenerContainerFactory.class);
          final var container = factory.createContainer("matching.commands");
          assertThat(container.getCommonErrorHandler())
              .isInstanceOf(CommonContainerStoppingErrorHandler.class);
          assertThat(container.getContainerProperties().getAckMode())
              .isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        });
  }

  @Test
  void disabledRiskObserverDoesNotCreateItsKafkaListenerFactory() {
    new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(RiskCdcDeliveryListenerConfiguration.class)
        .withPropertyValues("simplematch.risk-service.cdc-delivery.enabled=false")
        .run(context -> {
          assertThat(context).hasNotFailed();
          assertThat(context).doesNotHaveBean("riskCdcDeliveryListenerContainerFactory");
        });
  }
}
