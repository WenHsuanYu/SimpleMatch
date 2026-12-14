package com.simplematch.queryservice.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.simplematch.config.delivery.KafkaMatchingReadCursor;
import com.simplematch.queryservice.runtime.QueryProjectionApplicationService;
import com.simplematch.queryservice.store.QueryProjectionStore;
import java.time.Clock;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;

class QueryMatchingKafkaListenerFactoryTest {
  @Test
  void matchingFactoryStopsOnFailuresWithoutChangingAccountListenerFactory() {
    new ApplicationContextRunner()
        .withInitializer(
            context ->
                context.getBeanFactory()
                    .setConversionService(ApplicationConversionService.getSharedInstance()))
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(QueryProjectionConsumerConfiguration.class)
        .withBean(
            QueryProjectionApplicationService.class,
            () -> mock(QueryProjectionApplicationService.class))
        .withBean(QueryProjectionStore.class, () -> mock(QueryProjectionStore.class))
        .withBean(Clock.class, Clock::systemUTC)
        .withPropertyValues(
            "spring.kafka.listener.ack-mode=manual_immediate",
            "simplematch.matching.topology-profile=LOCAL_5_400")
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              final var matching =
                  context.getBean(
                      "queryMatchingKafkaListenerContainerFactory",
                      ConcurrentKafkaListenerContainerFactory.class);
              final var account =
                  context.getBean(
                      "kafkaListenerContainerFactory",
                      ConcurrentKafkaListenerContainerFactory.class);

              assertThat(matching).isNotSameAs(account);
              final var matchingContainer = matching.createContainer("matching.events");
              assertThat(matchingContainer.getContainerProperties().getAckMode())
                  .isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
              assertThat(matchingContainer.getCommonErrorHandler())
                  .isInstanceOf(CommonContainerStoppingErrorHandler.class);
              assertThat(matchingContainer.getContainerProperties().getConsumerRebalanceListener())
                  .isSameAs(context.getBean(
                      "queryMatchingReadCursor", KafkaMatchingReadCursor.class));
              final var accountContainer = account.createContainer("account.lifecycle");
              assertThat(accountContainer.getCommonErrorHandler()).isNull();
              assertThat(accountContainer.getContainerProperties().getConsumerRebalanceListener())
                  .isNull();
            });
  }
}
