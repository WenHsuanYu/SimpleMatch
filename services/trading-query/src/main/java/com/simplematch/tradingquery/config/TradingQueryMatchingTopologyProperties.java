package com.simplematch.tradingquery.config;

import com.simplematch.marketreference.MatchingTopologyProfile;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds the active Matching partition topology profile for trading-query. */
@ConfigurationProperties("simplematch.matching")
public record TradingQueryMatchingTopologyProperties(
    @DefaultValue("FIVE_PARTITIONS") MatchingTopologyProfile topologyProfile) {
  /** Rejects a missing topology profile during startup. */
  public TradingQueryMatchingTopologyProperties {
    if (topologyProfile == null) {
      throw new IllegalArgumentException("Matching topology profile is required");
    }
  }
}
