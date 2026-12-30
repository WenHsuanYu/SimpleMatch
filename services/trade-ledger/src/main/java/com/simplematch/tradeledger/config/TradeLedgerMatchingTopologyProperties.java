package com.simplematch.tradeledger.config;

import com.simplematch.marketreference.MatchingTopologyProfile;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds the active Matching partition topology profile for Trade Ledger. */
@ConfigurationProperties("simplematch.matching")
public record TradeLedgerMatchingTopologyProperties(
    @DefaultValue("FIVE_PARTITIONS") MatchingTopologyProfile topologyProfile) {
  /** Rejects a missing topology profile during startup. */
  public TradeLedgerMatchingTopologyProperties {
    if (topologyProfile == null) {
      throw new IllegalArgumentException("Matching topology profile is required");
    }
  }
}
