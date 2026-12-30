package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.fix.DailyFixSessionBoundary;
import com.simplematch.quickfixgateway.store.JdbcOperationAuditStore;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;

class QuickFixGatewayOperationsMetricsConfigurationTest {
  @Test
  void absentRegistryUsesDurableStore() {
    @SuppressWarnings("unchecked")
    final ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
    assertThat(new GatewayOperationsConfiguration(mock(DailyFixSessionBoundary.class))
        .gatewayOperationAuditStore(mock(JdbcTemplate.class), provider))
        .isInstanceOf(JdbcOperationAuditStore.class);
  }

  @Test
  void gaugeRegistrationFailureCannotPreventGateUse() {
    final var registry = new SimpleMeterRegistry();
    registry.config().meterFilter(new MeterFilter() {
      @Override
      public Meter.Id map(Meter.Id id) {
        throw new IllegalStateException("metrics registration unavailable");
      }
    });
    final var gate = new AdmissionGate();
    new GatewayOperationsConfiguration(mock(DailyFixSessionBoundary.class))
        .gatewayAdmissionMeterBinder(gate).bindTo(registry);
    assertThat(gate.open()).isTrue();
    assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
  }

  @Test
  void stateGaugesObserveTheLiveGlobalGateWithoutCreatingAnotherAuthority() {
    final AdmissionGate gate = new AdmissionGate();
    final var registry = new SimpleMeterRegistry();
    new GatewayOperationsConfiguration(mock(DailyFixSessionBoundary.class))
        .gatewayAdmissionMeterBinder(gate).bindTo(registry);

    assertThat(stateValue(registry, "pre_open")).isEqualTo(1.0);
    assertThat(stateValue(registry, "open")).isZero();
    assertThat(gate.open()).isTrue();
    assertThat(stateValue(registry, "open")).isEqualTo(1.0);
    gate.pauseNewOrders("MATCHING_LAGGING");
    assertThat(stateValue(registry, "open")).isZero();
    assertThat(stateValue(registry, "new_orders_paused")).isEqualTo(1.0);
  }

  private static double stateValue(MeterRegistry registry, String state) {
    return registry.get("simplematch.gateway.admission.state")
        .tag("state", state).gauge().value();
  }
}
