package com.simplematch.quickfixgateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** File locations owned by the QuickFIX gateway. */
@ConfigurationProperties("simplematch.quickfix-gateway")
public record GatewayFileProperties(String quickfixConfigPath) {
  /** Normalizes absent file settings to the gateway's defaults. */
  public GatewayFileProperties {
    quickfixConfigPath = defaultString(quickfixConfigPath, "config/quickfix/acceptor.cfg");
  }

  private static String defaultString(String value, String fallback) {
    return value == null || value.isBlank() ? fallback : value;
  }
}
