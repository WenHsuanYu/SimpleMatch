package com.simplematch.tradeledger;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Boots the rebuildable projection service. */
@SpringBootApplication(proxyBeanMethods = false)
public class TradeLedgerApplication {
  /** Starts the persistence service. */
  public static void main(String[] args) {
    SpringApplication.run(TradeLedgerApplication.class, args);
  }
}
