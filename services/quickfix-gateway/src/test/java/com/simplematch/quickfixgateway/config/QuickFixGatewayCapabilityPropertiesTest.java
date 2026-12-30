package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.UnboundConfigurationPropertiesException;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

class QuickFixGatewayCapabilityPropertiesTest {
  @Test
  void bindsEachCapabilityFromTheCanonicalSpringPropertyNamespace() {
    final StandardEnvironment environment = new StandardEnvironment();
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "test",
                java.util.Map.of(
                    "simplematch.quickfix-gateway.quickfix-config-path", "custom/acceptor.cfg",
                    "simplematch.quickfix-gateway.owner-id", "quickfix-gateway-1",
                    "simplematch.quickfix-gateway.risk-client.deadline-millis", "2300")));

    final GatewayFileProperties fileProperties =
        Binder.get(environment)
            .bind(
                "simplematch.quickfix-gateway",
                Bindable.of(GatewayFileProperties.class))
            .orElseThrow(() -> new IllegalStateException("file properties should bind"));

    final GatewayRuntimeProperties runtimeProperties =
        Binder.get(environment)
            .bind(
                "simplematch.quickfix-gateway",
                Bindable.of(GatewayRuntimeProperties.class))
            .orElseThrow(() -> new IllegalStateException("runtime properties should bind"));

    final GatewayRiskClientProperties riskClientProperties =
        Binder.get(environment)
            .bind(
                "simplematch.quickfix-gateway.risk-client",
                Bindable.of(GatewayRiskClientProperties.class))
            .orElseThrow(() -> new IllegalStateException("risk properties should bind"));

    assertThat(runtimeProperties.ownerId()).isEqualTo("quickfix-gateway-1");
    assertThat(riskClientProperties.deadlineMillis()).isEqualTo(2300);
    assertThat(fileProperties.quickfixConfigPath()).isEqualTo("custom/acceptor.cfg");
    assertThat(runtimeProperties.acceptorEnabled()).isTrue();
    assertThat(runtimeProperties.dataPlaneEnabled()).isTrue();
    assertThat(runtimeProperties.replayEnabled()).isTrue();
  }

  @Test
  void liveAcceptorRequiresStartupRecovery() {
    assertThatThrownBy(() -> new GatewayRuntimeProperties(null, true, true, false))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("replay-enabled");
    assertThat(new GatewayRuntimeProperties(null, false, false, false).replayEnabled())
        .isFalse();
  }

  @Test
  void rejectsInvalidRiskClientPolicy() {
    assertThatThrownBy(() -> new GatewayRiskClientProperties(-1))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("risk-client");
  }

  @Test
  void acceptsRetryPolicyAndRejectsRetiredBreakerOverride() {
    final var runner = new ApplicationContextRunner()
        .withUserConfiguration(RiskPropertiesConfiguration.class);
    runner.withPropertyValues(
            "simplematch.quickfix-gateway.risk-client.deadline-millis=1500",
            "simplematch.quickfix-gateway.risk-client.retry.max-attempts=3")
        .run(context -> assertThat(context).hasNotFailed());
    runner.withPropertyValues(
            "simplematch.quickfix-gateway.risk-client.breaker.open-duration-millis=2")
        .run(context -> {
          assertThat(context).hasFailed();
          assertThat(context.getStartupFailure())
              .hasRootCauseInstanceOf(UnboundConfigurationPropertiesException.class);
        });
  }

  @EnableConfigurationProperties(GatewayRiskClientProperties.class)
  static class RiskPropertiesConfiguration {}
}
