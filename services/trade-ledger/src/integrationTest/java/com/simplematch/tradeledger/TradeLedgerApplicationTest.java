package com.simplematch.tradeledger;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.EnvironmentProperties;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(properties = "spring.main.web-application-type=none")
@ActiveProfiles("local")
class TradeLedgerApplicationTest {
  @Autowired private EnvironmentProperties environmentProperties;
  @Autowired private JdbcTemplate jdbcTemplate;

  @DynamicPropertySource
  static void postgres(DynamicPropertyRegistry registry) {
    final var migrator = PostgresTestDatabase.create("trade-ledger");
    Flyway.configure().dataSource(migrator).schemas("persistence")
        .locations("classpath:db/migration/trade-ledger").load().migrate();
    final var runtime = PostgresTestDatabase.runtime(migrator);
    registry.add("spring.datasource.url", runtime::getUrl);
    registry.add("spring.datasource.username", runtime::getUsername);
    registry.add("spring.datasource.password", runtime::getPassword);
  }

  @DisplayName("Trade Ledger connects as its restricted Runtime owner")
  @Test
  void usesNativeDataSource() {
    assertThat(environmentProperties.environment()).isEqualTo("local");
    assertThat(jdbcTemplate.queryForObject("SELECT current_database()", String.class))
        .startsWith("simplematch_test_");
    assertThat(jdbcTemplate.queryForObject("SELECT current_schema()", String.class))
        .isEqualTo("persistence");
    assertThat(jdbcTemplate.queryForObject("SELECT current_user", String.class))
        .isEqualTo("persistence_runtime");
  }
}
