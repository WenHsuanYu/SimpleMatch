package com.simplematch.quickfixgateway.config;

import java.nio.file.Path;

/** Resolves the immutable runtime paths and owner identity of a gateway instance. */
public record GatewayRuntime(String env, Path quickfixConfigPath, String ownerId) {
  /** Creates a runtime descriptor with the default single-instance owner identity. */
  public GatewayRuntime(String env, Path quickfixConfigPath) {
    this(env, quickfixConfigPath, "quickfix-gateway-0");
  }
}
