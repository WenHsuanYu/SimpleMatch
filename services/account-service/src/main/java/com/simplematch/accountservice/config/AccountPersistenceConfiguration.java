package com.simplematch.accountservice.config;

import com.simplematch.accountservice.reservation.ReservationService;
import java.time.Clock;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Configures account-service persistence infrastructure. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({
  AccountServiceProperties.class,
  AccountMatchingTopologyProperties.class
})
public class AccountPersistenceConfiguration {
  @Bean
  Clock accountServiceClock() {
    return Clock.systemUTC();
  }

  /** Initializes approved daily buy limits at startup for the configured trading day. */
  @Bean
  ApplicationRunner dailyAccountLimitInitializer(
      AccountServiceProperties properties, ReservationService reservationService) {
    return args -> reservationService.initializeTradingDayLimits(properties.tradingDay());
  }
}
