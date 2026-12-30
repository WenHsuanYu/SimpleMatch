package com.simplematch.quickfixgateway.config;

import java.util.Properties;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Owns the infrastructure TLS keystore/truststore passwords for the QuickFIX/J acceptor. */
@ConfigurationProperties("simplematch.quickfix-gateway.fix-security")
public record GatewayFixSecurityProperties(String keyStorePassword, String trustStorePassword) {
  /** Normalizes omitted passwords to empty strings so startup validation fails closed. */
  public GatewayFixSecurityProperties {
    keyStorePassword = keyStorePassword == null ? "" : keyStorePassword;
    trustStorePassword = trustStorePassword == null ? "" : trustStorePassword;
  }

  /** Returns a redacted diagnostic summary without disclosing TLS store passwords. */
  @Override
  public String toString() {
    return "GatewayFixSecurityProperties[keyStorePassword=<redacted>, trustStorePassword=<redacted>]";
  }

  /** Returns only the whitelisted variables referenced by the QuickFIX TLS configuration. */
  public Properties quickfixVariables() {
    final Properties variables = new Properties();
    variables.setProperty("FIX_KEY_STORE_PASSWORD", keyStorePassword);
    variables.setProperty("FIX_TRUST_STORE_PASSWORD", trustStorePassword);
    return variables;
  }
}
