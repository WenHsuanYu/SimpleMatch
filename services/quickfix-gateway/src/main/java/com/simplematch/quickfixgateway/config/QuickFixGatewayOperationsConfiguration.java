package com.simplematch.quickfixgateway.config;

import com.simplematch.config.EnvironmentProperties;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import com.simplematch.quickfixgateway.operations.GatewayOperationAuditStore;
import com.simplematch.quickfixgateway.operations.GatewayOperationalCommandHandler;
import com.simplematch.quickfixgateway.operations.GatewayOperationalController;
import com.simplematch.quickfixgateway.operations.GatewayOperationalMonitor;
import com.simplematch.quickfixgateway.operations.GatewayOperationalPolicy;
import com.simplematch.quickfixgateway.operations.MeteredGatewayOperationAuditStore;
import com.simplematch.quickfixgateway.operations.TradingSessionClosePort;
import com.simplematch.quickfixgateway.operations.TradingSystemStatusEvaluator;
import com.simplematch.quickfixgateway.store.JdbcGatewayOperationAuditStore;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.time.Clock;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Locale;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Wires the single Gateway's technology-neutral operational admission authority. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class QuickFixGatewayOperationsConfiguration {
  /** Creates the Gateway-owned durable audit adapter for admission operations. */
  @Bean
  GatewayOperationAuditStore gatewayOperationAuditStore(
      JdbcTemplate jdbcTemplate, ObjectProvider<MeterRegistry> registryProvider) {
    final GatewayOperationAuditStore durable = new JdbcGatewayOperationAuditStore(jdbcTemplate);
    final MeterRegistry registry = registryProvider.getIfAvailable();
    return registry == null ? durable : new MeteredGatewayOperationAuditStore(durable, registry);
  }

  /** Shows the current global admission state without influencing its decisions. */
  @Bean
  MeterBinder gatewayAdmissionMeterBinder(GatewayAdmissionGate admissionGate) {
    return registry -> {
      for (GatewayAdmissionGate.State state : GatewayAdmissionGate.State.values()) {
        try {
          Gauge.builder("simplematch.gateway.admission.state", admissionGate,
              gate -> gate.state() == state ? 1.0 : 0.0)
              .description("One if the global Gateway gate is currently in this state")
              .tag("state", state.name().toLowerCase(Locale.ROOT))
              .register(registry);
        } catch (RuntimeException telemetryFailure) {
          // The actual Gate remains available even when optional registration fails.
        }
      }
    };
  }

  /** Creates the immutable policy used by the domain evaluator and controller. */
  @Bean
  GatewayOperationalPolicy gatewayOperationalPolicy(
      QuickFixGatewayOperationsProperties properties) {
    return new GatewayOperationalPolicy(
        properties.requiredConsecutiveOpenEligibleChecks(),
        properties.staleStatusAfter(),
        properties.warningOldestEventAfter(),
        properties.pauseOldestEventAfter(),
        ZoneId.of(properties.sessionZone()),
        LocalTime.parse(properties.sessionCloseTime()),
        properties.automaticCloseEnabled());
  }

  /** Resolves the single explicitly configured Matching topology for Gateway admission. */
  @Bean
  MatchingTopologyProfile matchingTopologyProfile(
      @Value("${simplematch.matching.topology-profile}") MatchingTopologyProfile profile) {
    return profile;
  }

  /** Creates the pure readiness evaluator using the same selected topology as its observers. */
  @Bean
  TradingSystemStatusEvaluator tradingSystemStatusEvaluator(
      QuickFixGatewayOperationsProperties properties, MatchingTopologyProfile profile) {
    return new TradingSystemStatusEvaluator(
        profile,
        properties.staleStatusAfter(),
        properties.warningOldestEventAfter(),
        properties.pauseOldestEventAfter());
  }

  /** Creates the single Gateway application controller for all trading-day admission commands. */
  @Bean
  GatewayOperationalController gatewayOperationalController(
      GatewayAdmissionGate admissionGate,
      TradingSystemStatusEvaluator statusEvaluator,
      GatewayOperationalPolicy policy,
      GatewayOperationAuditStore auditStore,
      TradingSessionClosePort tradingSessionClosePort,
      Clock quickFixGatewayClock,
      EnvironmentProperties environmentProperties) {
    if (!"local".equals(environmentProperties.environment())) {
      return new GatewayOperationalController(admissionGate, statusEvaluator, policy, auditStore,
          tradingSessionClosePort, quickFixGatewayClock);
    }
    return GatewayOperationalController.local(
        admissionGate,
        statusEvaluator,
        policy,
        auditStore,
        tradingSessionClosePort,
        quickFixGatewayClock);
  }

  /** Creates the sole transport-neutral command boundary for Gateway admission operations. */
  @Bean
  GatewayOperationalCommandHandler gatewayOperationalCommandHandler(
      GatewayOperationalController controller) {
    return new GatewayOperationalCommandHandler(controller);
  }

  /** Creates the scheduled adapter for stale-status protection and automatic session close. */
  @Bean
  @ConditionalOnProperty(
      name = "simplematch.quickfix-gateway.operations.monitor-enabled",
      havingValue = "true",
      matchIfMissing = true)
  GatewayOperationalMonitor gatewayOperationalMonitor(GatewayOperationalController controller) {
    return new GatewayOperationalMonitor(controller);
  }
}
