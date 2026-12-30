package com.simplematch.tradingquery;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Boots the independent durable read-side query service. */
@SpringBootApplication(proxyBeanMethods = false)
public class TradingQueryApplication {
  /** Starts the query service process. */
  public static void main(String[] args) {
    SpringApplication.run(TradingQueryApplication.class, args);
  }
}
