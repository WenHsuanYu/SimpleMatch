package com.simplematch.quickfixgateway.config;

import com.simplematch.config.EnvironmentProperties;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.fix.DailyFixSessionBoundary;
import com.simplematch.quickfixgateway.operations.GatewayAdmissionAutomation;
import com.simplematch.quickfixgateway.operations.GatewayOperationalController;
import com.simplematch.quickfixgateway.operations.MeteredOperationAuditStore;
import com.simplematch.quickfixgateway.operations.OperationAuditStore;
import com.simplematch.quickfixgateway.operations.OperationalCommandHandler;
import com.simplematch.quickfixgateway.operations.OperationalMonitor;
import com.simplematch.quickfixgateway.operations.OperationalPolicy;
import com.simplematch.quickfixgateway.operations.TradingSessionClosePort;
import com.simplematch.quickfixgateway.operations.TradingSystemStatusEvaluator;
import com.simplematch.quickfixgateway.store.JdbcOperationAuditStore;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.time.Clock;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Wires the single Gateway's technology-neutral operational admission authority. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(GatewayMatchingTopologyProperties.class)
@EnableScheduling
public class GatewayOperationsConfiguration {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(GatewayOperationsConfiguration.class);
  private final DailyFixSessionBoundary sessionBoundary;

  /** Creates operational wiring bound to the daily FIX session close marker. */
  public GatewayOperationsConfiguration(DailyFixSessionBoundary sessionBoundary) {
    this.sessionBoundary = sessionBoundary;
  }

  /** Creates the Gateway-owned durable audit adapter for admission operations. */
  @Bean
  OperationAuditStore gatewayOperationAuditStore(
      JdbcTemplate jdbcTemplate, ObjectProvider<MeterRegistry> registryProvider) {
    final OperationAuditStore durable = new JdbcOperationAuditStore(jdbcTemplate);
    final MeterRegistry registry = registryProvider.getIfAvailable();
    return registry == null ? durable : new MeteredOperationAuditStore(durable, registry);
  }

  /** Shows the current global admission state without influencing its decisions. */
  @Bean
  MeterBinder gatewayAdmissionMeterBinder(AdmissionGate admissionGate) {
    return registry -> {
      for (AdmissionGate.State state : AdmissionGate.State.values()) {
        try {
          Gauge.builder("simplematch.gateway.admission.state", admissionGate,
              gate -> gate.state() == state ? 1.0 : 0.0)
              .description("One if the global Gateway gate is currently in this state")
              .tag("state", state.name().toLowerCase(Locale.ROOT))
              .register(registry);
        } catch (RuntimeException telemetryFailure) {
          // The actual Gate remains available even when optional registration fails.
          LOGGER.warn("Failed to register gateway admission state gauge for state={}",
              state, telemetryFailure);
        }
      }
    };
  }

  /** Creates the immutable policy used by the domain evaluator and controller. */
  @Bean
  OperationalPolicy gatewayOperationalPolicy(
      GatewayOperationsProperties properties, EnvironmentProperties environmentProperties) {
    return new OperationalPolicy(
        new OperationalPolicy.AdmissionThresholds(
            properties.admission().requiredConsecutiveOpenEligibleChecks(),
            properties.admission().staleStatusAfter(),
            properties.admission().warningOldestEventAfter(),
            properties.admission().pauseOldestEventAfter()),
        "local".equals(environmentProperties.environment()));
  }

  /** Resolves the single explicitly configured Matching topology for Gateway admission. */
  @Bean
  MatchingTopologyProfile matchingTopologyProfile(
      GatewayMatchingTopologyProperties topologyProperties) {
    return topologyProperties.topologyProfile();
  }

  /** Creates the pure readiness evaluator using the same selected topology as its observers. */
  @Bean
  TradingSystemStatusEvaluator tradingSystemStatusEvaluator(
      GatewayOperationsProperties properties, MatchingTopologyProfile profile) {
    return new TradingSystemStatusEvaluator(
        profile,
        properties.admission().staleStatusAfter(),
        properties.admission().warningOldestEventAfter(),
        properties.admission().pauseOldestEventAfter());
  }

  /** Creates the automatic gate-protection and explicit session-close collaborator. */
  @Bean
  GatewayAdmissionAutomation gatewayAdmissionAutomation(
      AdmissionGate admissionGate,
      OperationalPolicy policy,
      TradingSessionClosePort tradingSessionClosePort,
      Clock quickFixGatewayClock) {
    return new GatewayAdmissionAutomation(
            admissionGate, policy, tradingSessionClosePort, quickFixGatewayClock)
        .withDurableCloseMarker(sessionBoundary::recordCloseRequested);
  }

  /** Creates the single Gateway application controller for all trading-day admission commands. */
  @Bean
  GatewayOperationalController gatewayOperationalController(
      GatewayAdmissionAutomation automation,
      TradingSystemStatusEvaluator statusEvaluator,
      OperationAuditStore auditStore,
      DurableIntentReplayService recovery) {
    return new GatewayOperationalController(automation, statusEvaluator, auditStore, recovery);
  }

  /** Creates the sole transport-neutral command boundary for Gateway admission operations. */
  @Bean
  OperationalCommandHandler gatewayOperationalCommandHandler(
      GatewayOperationalController controller) {
    return new OperationalCommandHandler(controller);
  }

  /** Creates the scheduled adapter for stale-status protection and pending close retries. */
  @Bean
  @ConditionalOnProperty(
      name = "simplematch.quickfix-gateway.operations.monitor.enabled",
      havingValue = "true",
      matchIfMissing = true)
  OperationalMonitor gatewayOperationalMonitor(GatewayOperationalController controller) {
    return new OperationalMonitor(controller);
  }
}
