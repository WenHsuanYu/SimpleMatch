package com.simplematch.quickfixgateway.config;

import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.fix.DailyFixSessionBoundary;
import com.simplematch.quickfixgateway.fix.FixSessionAccess;
import com.simplematch.quickfixgateway.fix.FixSessionOwnership;
import com.simplematch.quickfixgateway.fix.InboundFixMessageHandler;
import com.simplematch.quickfixgateway.fix.JdbcFixAccessStore;
import com.simplematch.quickfixgateway.fix.QuickFixAcceptorFactory;
import com.simplematch.quickfixgateway.fix.QuickFixAcceptorLifecycle;
import com.simplematch.quickfixgateway.fix.QuickFixApplicationAdapter;
import com.simplematch.quickfixgateway.fix.QuickFixJdbcAcceptorFactory;
import com.simplematch.quickfixgateway.health.GatewayReadinessHealthIndicator;
import com.simplematch.quickfixgateway.health.GatewayStartupLifecycle;
import com.simplematch.quickfixgateway.health.GatewayStartupRecovery;
import com.simplematch.quickfixgateway.health.GatewayStartupState;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Wires the QuickFIX gateway's ingress, readiness, and startup lifecycle. */
@Configuration(proxyBeanMethods = false)
public class GatewayLifecycleConfiguration {
  private final GatewayRuntime runtime;
  private final GatewayFixSecurityProperties fixSecurity;
  private final DailyFixSessionBoundary sessionBoundary;

  /** Creates gateway lifecycle wiring bound to its resolved runtime, TLS, and day boundary. */
  public GatewayLifecycleConfiguration(
      GatewayRuntime runtime,
      GatewayFixSecurityProperties fixSecurity,
      DailyFixSessionBoundary sessionBoundary) {
    this.runtime = runtime;
    this.fixSecurity = fixSecurity;
    this.sessionBoundary = sessionBoundary;
  }

  @Bean
  GatewayStartupRecovery quickFixGatewayStartupRecovery(
      DurableIntentReplayService replayService,
      AdmissionGate admissionGate,
      GatewayRuntimeProperties runtimeProperties) {
    if (runtimeProperties.replayEnabled()) {
      return () -> {
        if (sessionBoundary.isCloseRequested()) {
          admissionGate.closeDay();
        }
        return replayService.replayAll();
      };
    }
    return () -> 0;
  }

  @Bean
  GatewayStartupState quickFixGatewayStartupState() {
    return new GatewayStartupState();
  }

  @Bean
  FixSessionOwnership fixSessionOwnership() {
    return new FixSessionOwnership();
  }

  @Bean
  GatewayStartupLifecycle quickFixGatewayStartupLifecycle(
      GatewayStartupRecovery startupRecovery,
      GatewayStartupState startupState) {
    return new GatewayStartupLifecycle(runtime.ownerId(), startupRecovery, startupState);
  }

  @Bean("quickfixGatewayReadyHealthIndicator")
  GatewayReadinessHealthIndicator quickfixGatewayReadyHealthIndicator(
      GatewayStartupState startupState,
      ObjectProvider<QuickFixAcceptorLifecycle> acceptorLifecycleProvider,
      GatewayRuntimeProperties runtimeProperties) {
    return new GatewayReadinessHealthIndicator(
        startupState,
        runtimeProperties.acceptorEnabled(),
        () -> {
          final QuickFixAcceptorLifecycle lifecycle = acceptorLifecycleProvider.getIfAvailable();
          return lifecycle != null && lifecycle.isRunning();
        });
  }

  @Bean
  JdbcFixAccessStore fixAccessStore(JdbcClient jdbcClient) {
    return new JdbcFixAccessStore(jdbcClient);
  }

  @Bean
  FixSessionAccess fixSessionAccess(DurableIntentStore intentStore) {
    return new FixSessionAccess(List.of(), List.of(), intentStore);
  }

  @Bean
  QuickFixApplicationAdapter quickFixApplicationAdapter(
      InboundFixMessageHandler inboundFixMessageHandler,
      FixSessionOwnership sessionOwnership,
      FixSessionAccess sessionAccess) {
    return new QuickFixApplicationAdapter(
        inboundFixMessageHandler, sessionOwnership, runtime.ownerId(), sessionAccess);
  }

  /** Creates the JDBC-backed persistence factory used only when the socket acceptor starts. */
  @Bean
  QuickFixAcceptorFactory quickFixAcceptorFactory(DataSource dataSource) {
    return new QuickFixJdbcAcceptorFactory(() -> dataSource);
  }

  @Bean
  @ConditionalOnProperty(
      name = "simplematch.quickfix-gateway.acceptor-enabled",
      havingValue = "true",
      matchIfMissing = true)
  QuickFixAcceptorLifecycle quickFixAcceptorLifecycle(
      QuickFixApplicationAdapter application,
      QuickFixAcceptorFactory acceptorFactory,
      JdbcFixAccessStore fixAccessStore,
      FixSessionAccess sessionAccess) {
    return QuickFixAcceptorLifecycle.builder(application, runtime, acceptorFactory)
        .variables(fixSecurity.quickfixVariables())
        .beforeStart(
            () -> {
              sessionBoundary.prepareForTradingDay();
              final JdbcFixAccessStore.AccessSnapshot snapshot =
                  fixAccessStore.loadActiveSnapshot();
              sessionAccess.reload(snapshot.counterparties(), snapshot.clients());
            })
        .build();
  }
}
