package com.simplematch.riskservice.config;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import com.simplematch.riskservice.admission.BackpressurePolicy;
import com.simplematch.riskservice.admission.CdcLagBackpressurePolicy;
import com.simplematch.riskservice.admission.CdcLagReader;
import com.simplematch.riskservice.admission.NoopBackpressurePolicy;
import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class RiskServiceConfigurationTest {
  private final Clock clock = Clock.systemUTC();
  private final RiskAdmissionConfiguration configuration =
      new RiskAdmissionConfiguration(clock, null);
  private final CdcLagReader unusedReader = metricName -> null;

  @Test
  void usesNoopPolicyOnlyWhenCdcBackpressureIsExplicitlyDisabled() {
    final BackpressurePolicy policy =
        configuration.admissionBackpressurePolicy(unusedReader, properties(false));

    assertInstanceOf(NoopBackpressurePolicy.class, policy);
  }

  @Test
  void usesCdcLagPolicyWhenCdcBackpressureIsEnabled() {
    final BackpressurePolicy policy =
        configuration.admissionBackpressurePolicy(unusedReader, properties(true));

    assertInstanceOf(CdcLagBackpressurePolicy.class, policy);
  }

  private static RiskProperties properties(boolean enabled) {
    return new RiskProperties(
        new RiskProperties.AdmissionProperties(
            enabled, "matching.commands", 10_000L, Duration.ofSeconds(30)));
  }
}
