package com.simplematch.tradeledger.config;

import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Configures Trade Ledger's application clock. */
@Configuration(proxyBeanMethods = false)
public class TradeLedgerConfiguration {
  /** Supplies one UTC clock to transaction and progress writers. */
  @Bean
  Clock tradeLedgerClock() {
    return Clock.systemUTC();
  }
}
