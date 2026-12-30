package com.simplematch.riskservice.config;

import com.simplematch.marketreference.MatchingTopologyProfile;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds the active Matching partition topology profile for risk-service. */
@ConfigurationProperties("simplematch.matching")
public record RiskMatchingTopologyProperties(
    @DefaultValue("FIVE_PARTITIONS") MatchingTopologyProfile topologyProfile) {
  /** Rejects a missing topology profile during startup. */
  public RiskMatchingTopologyProperties {
    if (topologyProfile == null) {
      throw new IllegalArgumentException("Matching topology profile is required");
    }
  }
}
