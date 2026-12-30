package com.simplematch.marketdata.store;

import io.micrometer.observation.ObservationRegistry;
import java.sql.Connection;
import java.time.Duration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/** Boot entry point for one restricted, source-backed Market Data owner. */
@SpringBootApplication(proxyBeanMethods = false)
@EnableConfigurationProperties(MarketDataProperties.class)
public class MarketDataApplication {
  private static final String RUNTIME_ROLE = "market_data_runtime";

  /** Launches the Market Data service application. */
  public static void main(String[] args) {
    SpringApplication.run(MarketDataApplication.class, args);
  }

  @Bean(destroyMethod = "close")
  MarketDataRuntime marketDataRuntime(
      MarketDataProperties properties,
      DataSourceTransactionManager transactions,
      ObservationRegistry observationRegistry) {
    return MarketDataRuntime.builder(
            properties.source().toRuntimeSource(),
            properties.grpc().toRuntimeListener(),
            transactions)
        .databaseTimeouts(properties.database().toDatabaseTimeouts())
        .startupTimeout(properties.startupTimeout())
        .observationRegistry(observationRegistry)
        .start();
  }

  static void requireRuntimePrincipal(Connection connection) {
    requireRuntimePrincipal(connection, JdbcTransactionDeadline.DEFAULT_QUERY_TIMEOUT);
  }

  static void requireRuntimePrincipal(Connection connection, Duration queryTimeout) {
    final var jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
    jdbc.setQueryTimeout(JdbcTransactionDeadline.toQueryTimeoutSeconds(queryTimeout));
    final boolean allowed =
        JdbcClient.create(jdbc)
            .sql("SELECT session_user, current_user")
            .query((identity, rowNum) ->
                RUNTIME_ROLE.equals(identity.getString(1))
                    && RUNTIME_ROLE.equals(identity.getString(2)))
            .optional()
            .orElse(false);
    if (!allowed) {
      throw new IllegalStateException(
          "Market Data requires its dedicated non-migrator runtime principal");
    }
  }
}
