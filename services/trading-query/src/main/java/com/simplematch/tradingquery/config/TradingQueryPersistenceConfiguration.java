package com.simplematch.tradingquery.config;

import com.simplematch.tradingquery.runtime.AuthorizedReadService;
import com.simplematch.tradingquery.runtime.ProjectionApplicationService;
import com.simplematch.tradingquery.store.JdbcProjectionStore;
import com.simplematch.tradingquery.store.ProjectionStore;
import java.time.Clock;
import java.time.LocalDate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

/** Composes the query service's JDBC adapters and application transaction boundaries. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({
  TradingQueryProperties.class,
  TradingQueryMatchingTopologyProperties.class
})
public class TradingQueryPersistenceConfiguration {

  /** Supplies timestamps for source checkpoints and read-model freshness. */
  @Bean
  Clock queryServiceClock() {
    return Clock.systemUTC();
  }

  /** Creates the durable read-model repository. */
  @Bean
  ProjectionStore queryProjectionStore(
      JdbcTemplate jdbcTemplate, TradingQueryMatchingTopologyProperties topology) {
    return new JdbcProjectionStore(jdbcTemplate, topology.topologyProfile());
  }

  /** Creates the transaction-owning projection application service. */
  @Bean
  ProjectionApplicationService queryProjectionApplicationService(
      ProjectionStore queryProjectionStore) {
    return new ProjectionApplicationService(queryProjectionStore);
  }

  /** Creates the shared business-read module with operation-owned snapshots. */
  @Bean
  AuthorizedReadService queryAuthorizedReadService(
      ProjectionStore queryProjectionStore,
      PlatformTransactionManager transactionManager,
      TradingQueryProperties properties) {
    final String day = properties.tradingDay();
    return new AuthorizedReadService(
        queryProjectionStore,
        transactionManager,
        day.isBlank() ? null : LocalDate.parse(day),
        properties.readTransactionTimeoutSeconds());
  }
}
