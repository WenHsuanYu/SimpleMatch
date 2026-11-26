package com.simplematch.marketdataprojection;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.EnvironmentProperties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.test.context.ActiveProfiles;

/** Verifies that the non-critical projection can boot without enabling Kafka or Redis delivery. */
@SpringBootTest(
    properties = {
      "spring.main.web-application-type=none",
      "simplematch.market-data-projection.matching-events.enabled=false",
      "simplematch.market-data-projection.redis.enabled=false"
    })
@ActiveProfiles("test")
class MarketDataProjectionApplicationTest {
  @Autowired private EnvironmentProperties environmentProperties;
  @Autowired private ConsumerFactory<?, ?> consumerFactory;

  @Test
  void finalEventConsumerUsesReadCommittedIsolation() {
    assertThat(consumerFactory.getConfigurationProperties())
        .containsEntry(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
  }

  @Test
  void loadsItsSharedPlatformConfiguration() {
    assertThat(environmentProperties.environment()).isEqualTo("test");
  }

}
