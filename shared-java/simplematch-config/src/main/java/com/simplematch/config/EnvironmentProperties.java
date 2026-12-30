package com.simplematch.config;

/** Resolved deployment-environment identity derived from the single active Spring profile. */
public record EnvironmentProperties(String environment) {
  /** Normalizes a blank environment name to {@code local}. */
  public EnvironmentProperties {
    environment = environment == null || environment.isBlank() ? "local" : environment;
  }
}
