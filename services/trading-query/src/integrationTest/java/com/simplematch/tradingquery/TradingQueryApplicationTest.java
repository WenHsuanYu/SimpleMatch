package com.simplematch.tradingquery;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.tradingquery.store.ProjectionTestDatabase;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest
@ActiveProfiles("test")
class TradingQueryApplicationTest {
  @DynamicPropertySource
  static void postgres(DynamicPropertyRegistry registry) {
    final var runtime = ProjectionTestDatabase.open();
    registry.add("spring.datasource.url", runtime::getUrl);
    registry.add("spring.datasource.username", runtime::getUsername);
    registry.add("spring.datasource.password", runtime::getPassword);
  }

  @Autowired private JdbcTemplate jdbcTemplate;

  @Autowired private KafkaListenerEndpointRegistry listenerRegistry;

  @DisplayName("trading-query connects as its restricted Runtime owner")
  @Test
  void usesNativeDataSource() {
    assertThat(jdbcTemplate.queryForObject("SELECT current_database()", String.class))
        .startsWith("simplematch_test_");
    assertThat(jdbcTemplate.queryForObject("SELECT CURRENT_SCHEMA()", String.class))
        .isEqualTo("query_service");
    assertThat(jdbcTemplate.queryForObject("SELECT CURRENT_USER", String.class))
        .isEqualTo("query_service_runtime");
  }

  @DisplayName("query registers both independent source listeners")
  @Test
  void ownsBothProjectionListeners() {
    assertThat(listenerRegistry.getListenerContainer("query-service-matching-events")).isNotNull();
    assertThat(listenerRegistry.getListenerContainer("query-service-account-lifecycle"))
        .isNotNull();

  }
}
