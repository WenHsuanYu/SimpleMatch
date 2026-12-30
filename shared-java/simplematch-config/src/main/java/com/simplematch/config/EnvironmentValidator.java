package com.simplematch.config;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import org.springframework.core.env.ConfigurableEnvironment;

/** Resolves and validates the single active environment profile during startup. */
public final class EnvironmentValidator {
  private static final Set<String> ENVIRONMENT_PROFILES =
      Set.of("local", "test", "staging", "production");

  /**
   * Resolves the single active Spring environment profile and validates Matching topology
   * agreement.
   *
   * @param environment Spring's resolved environment
   * @return the active environment profile name ({@code local}, {@code test}, {@code staging}, or
   *     {@code production})
   */
  public String resolveAndValidate(ConfigurableEnvironment environment) {
    final Set<String> activeEnvironmentProfiles = activeEnvironmentProfiles(environment);
    if (activeEnvironmentProfiles.size() != 1) {
      throw new IllegalStateException(
          "Exactly one SimpleMatch environment profile must be active: " + ENVIRONMENT_PROFILES);
    }

    final String activeEnvironment = activeEnvironmentProfiles.iterator().next();
    final String topology = environment.getProperty("simplematch.matching.topology-profile");
    final boolean external =
        "staging".equals(activeEnvironment) || "production".equals(activeEnvironment);
    final String expectedTopology = external ? "FIFTEEN_PARTITIONS" : "FIVE_PARTITIONS";
    if (topology != null && !expectedTopology.equals(topology)) {
      throw new IllegalStateException("Matching topology must be " + expectedTopology + ".");
    }
    return activeEnvironment;
  }

  private Set<String> activeEnvironmentProfiles(ConfigurableEnvironment environment) {
    final String[] configuredProfiles =
        environment.getActiveProfiles().length == 0
            ? environment.getDefaultProfiles()
            : environment.getActiveProfiles();
    final Set<String> activeProfiles = new LinkedHashSet<>();
    Arrays.stream(configuredProfiles)
        .map(profile -> profile.toLowerCase(Locale.ROOT))
        .filter(ENVIRONMENT_PROFILES::contains)
        .forEach(activeProfiles::add);
    return activeProfiles;
  }
}
