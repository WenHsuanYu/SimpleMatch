package com.simplematch.accountservice.config;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds the active Matching partition topology profile for account-service. */
@ConfigurationProperties("simplematch.matching")
public record AccountMatchingTopologyProperties(
    @DefaultValue("FIVE_PARTITIONS") MatchingTopologyProfile topologyProfile) {
  /** Rejects missing topology profile during startup. */
  public AccountMatchingTopologyProperties {
    Objects.requireNonNull(topologyProfile, "topologyProfile");
  }
}
