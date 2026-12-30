package com.simplematch.riskservice.config;

import com.simplematch.riskservice.admission.CdcLagReader;
import com.simplematch.riskservice.outbox.OutboxRepository;
import com.simplematch.riskservice.store.JdbcCdcLagReader;
import com.simplematch.riskservice.store.JdbcOutboxRepository;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Configures Risk service persistence infrastructure. */
@Configuration(proxyBeanMethods = false)
class RiskPersistenceConfiguration {
  @Bean
  Clock riskServiceClock() {
    return Clock.systemUTC();
  }

  @Bean
  CdcLagReader cdcLagReader(JdbcClient jdbcClient) {
    return new JdbcCdcLagReader(jdbcClient);
  }

  @Bean
  OutboxRepository admissionOutboxRepository(JdbcTemplate riskJdbcTemplate) {
    return new JdbcOutboxRepository(riskJdbcTemplate);
  }
}
