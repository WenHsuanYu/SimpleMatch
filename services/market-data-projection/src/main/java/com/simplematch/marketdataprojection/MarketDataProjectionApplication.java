package com.simplematch.marketdataprojection;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Boots the non-critical, rebuildable runtime market-data projection. */
@SpringBootApplication
public class MarketDataProjectionApplication {
  /** Keeps the configuration class subclassable without exposing a public constructor. */
  MarketDataProjectionApplication() {}

  /** Starts the projection runtime. */
  public static void main(String[] args) {
    SpringApplication.run(MarketDataProjectionApplication.class, args);
  }
}
