package com.simplematch.tradeledger.kafka;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatus;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Internal live-observation adapter for Trade Ledger's critical consumer. */
@RestController
@RequestMapping("/internal/critical-consumer-status")
public final class HttpCriticalConsumerStatusController {
  private final CriticalConsumerOperationalStatusProvider provider;
  private final MatchingEventStatus consumerStatus;

  /** Creates the HTTP adapter over Trade Ledger-owned durable quarantine evidence. */
  public HttpCriticalConsumerStatusController(
      CriticalConsumerOperationalStatusProvider provider,
      MatchingEventStatus consumerStatus) {
    this.provider = provider;
    this.consumerStatus = consumerStatus;
  }

  /** Returns Trade Ledger's current durable quarantine observation. */
  @GetMapping
  public CriticalConsumerOperationalStatus status() {
    return provider.current(consumerStatus::oldestUnprocessedAgeMillis);
  }
}
