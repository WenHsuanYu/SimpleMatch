package com.simplematch.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.EnvironmentProperties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = {"spring.main.web-application-type=none"})
@ActiveProfiles("test")
class PersistenceApplicationTest {
  @Autowired private EnvironmentProperties environmentProperties;

  @Autowired private ConsumerFactory<?, ?> consumerFactory;

  @DisplayName("Persistence final-event consumer configures Kafka read_committed isolation")
  @Test
  void finalEventConsumerUsesReadCommittedIsolation() {
    assertThat(consumerFactory.getConfigurationProperties())
        .containsEntry(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
  }

  @DisplayName("Persistence loads shared configuration at startup")
  @Test
  void contextLoadsWithSharedConfig() {
    assertThat(environmentProperties.environment()).isEqualTo("test");
  }
}
