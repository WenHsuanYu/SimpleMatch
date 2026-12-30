package com.simplematch.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.mock.env.MockEnvironment;

class EnvironmentValidatorTest {
  private final EnvironmentValidator validator =
      new EnvironmentValidator();

  @Test
  void rejectsMultipleEnvironmentProfiles() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("local", "test");

    assertThatThrownBy(() -> validator.resolveAndValidate(environment))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Exactly one");
  }

  @Test
  void rejectsMissingEnvironmentProfile() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("custom-only");

    assertThatThrownBy(() -> validator.resolveAndValidate(environment))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Exactly one");
  }

  @ParameterizedTest
  @CsvSource({
      "local,FIVE_PARTITIONS,FIFTEEN_PARTITIONS",
      "local,FIVE_PARTITIONS,LOCAL_5_400",
      "test,FIVE_PARTITIONS,FIFTEEN_PARTITIONS",
      "staging,FIFTEEN_PARTITIONS,FIVE_PARTITIONS",
      "production,FIFTEEN_PARTITIONS,FIVE_PARTITIONS"
  })
  void acceptsOnlyEnvironmentConsistentTopology(
      String environment, String profile, String mismatchedProfile) {
    final MockEnvironment resolved = new MockEnvironment()
        .withProperty("simplematch.matching.topology-profile", profile);
    resolved.setActiveProfiles(environment);
    assertThat(validator.resolveAndValidate(resolved)).isEqualTo(environment);
    resolved.setProperty("simplematch.matching.topology-profile", mismatchedProfile);
    assertThatThrownBy(() -> validator.resolveAndValidate(resolved))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("topology");
  }
}
