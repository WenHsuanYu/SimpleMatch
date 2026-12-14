package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import com.simplematch.quickfixgateway.operations.MeteredGatewayOperationAuditStore;
import com.simplematch.quickfixgateway.store.JdbcGatewayOperationAuditStore;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;

class QuickFixGatewayOperationsMetricsConfigurationTest {
  @Test
  void optionalRegistryDecoratesTheDurableAuditWithoutReplacingItsStore() {
    final var registry = new SimpleMeterRegistry();
    @SuppressWarnings("unchecked")
    final ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(registry);

    final var audit = new QuickFixGatewayOperationsConfiguration()
        .gatewayOperationAuditStore(mock(JdbcTemplate.class), provider);

    assertThat(audit).isInstanceOf(MeteredGatewayOperationAuditStore.class);
  }

  @Test
  void absentRegistryUsesDurableStore() {
    @SuppressWarnings("unchecked")
    final ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
    assertThat(new QuickFixGatewayOperationsConfiguration()
        .gatewayOperationAuditStore(mock(JdbcTemplate.class), provider))
        .isInstanceOf(JdbcGatewayOperationAuditStore.class);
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
    final var gate = new GatewayAdmissionGate();
    new QuickFixGatewayOperationsConfiguration().gatewayAdmissionMeterBinder(gate).bindTo(registry);
    assertThat(gate.open()).isTrue();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
  }

  @Test
  void stateGaugesObserveTheLiveGlobalGateWithoutCreatingAnotherAuthority() {
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final var registry = new SimpleMeterRegistry();
    new QuickFixGatewayOperationsConfiguration()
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
