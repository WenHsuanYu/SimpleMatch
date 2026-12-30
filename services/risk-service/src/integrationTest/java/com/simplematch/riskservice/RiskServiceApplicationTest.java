package com.simplematch.riskservice;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;

@SpringBootTest(
    properties = {
      "spring.grpc.server.enabled=false",
      "simplematch.risk-service.scheduling-enabled=false",
      "simplematch.risk-service.market-reference.artifact-location="
          + "classpath:/market-reference/market_reference_local.json",
      "simplematch.risk-service.market-reference.trading-day=2026-08-11",
      "simplematch.risk-service.market-reference.matching-image-digest=sha256:"
          + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
          + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "spring.main.web-application-type=none"
    })
@ActiveProfiles("test")
class RiskServiceApplicationTest {
  private static final DriverManagerDataSource DATABASE = database();

  @Autowired private ApplicationContext applicationContext;

  @Autowired private JdbcTemplate jdbcTemplate;

  @DynamicPropertySource
  static void configureDataSource(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", DATABASE::getUrl);
    registry.add("spring.datasource.username", DATABASE::getUsername);
    registry.add("spring.datasource.password", DATABASE::getPassword);
  }

  private static DriverManagerDataSource database() {
    final var source = PostgresTestDatabase.create("risk-service");
    Flyway.configure().dataSource(source).schemas("risk_service")
        .defaultSchema("risk_service").locations("classpath:db/migration/risk-service")
        .load().migrate();
    return PostgresTestDatabase.runtime(source);
  }

  @Test
  void dataSourceUsesNativeJdbcPropertiesWithBoundedTransactions() {
    assertThat(jdbcTemplate.queryForObject("SELECT CURRENT_SCHEMA()", String.class))
        .isEqualTo("risk_service");
    assertThat(jdbcTemplate.queryForObject("SELECT CURRENT_USER", String.class))
        .isEqualTo("risk_service_runtime");
    final var manager = applicationContext.getBean(AbstractPlatformTransactionManager.class);
    assertThat(manager.getDefaultTimeout()).isEqualTo(8);
  }

  @Test
  void startupPublishesInitialOpenBarriersForConfiguredTopologyPartitions() {
    final var partitions = jdbcTemplate.queryForList(
        "SELECT kafka_partition_id FROM risk_service.outbox "
            + "WHERE aggregate_type = 'trading_session' AND aggregate_id = '2026-08-11-regular' "
            + "ORDER BY kafka_partition_id",
        Integer.class);
    assertThat(partitions).containsExactly(0, 1, 2, 3, 4);
  }
}
