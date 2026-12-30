package com.simplematch.quickfixgateway.config;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds the active Matching partition topology profile for quickfix-gateway. */
@ConfigurationProperties("simplematch.matching")
public record GatewayMatchingTopologyProperties(
    @DefaultValue("FIVE_PARTITIONS") MatchingTopologyProfile topologyProfile) {
  /** Rejects missing topology profile during startup. */
  public GatewayMatchingTopologyProperties {
    Objects.requireNonNull(topologyProfile, "topologyProfile");
  }
}
