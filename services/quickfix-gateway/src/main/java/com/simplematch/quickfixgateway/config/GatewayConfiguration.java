package com.simplematch.quickfixgateway.config;

import com.simplematch.config.EnvironmentProperties;
import com.simplematch.contracts.v2.VenueMic;
import com.simplematch.quickfixgateway.fix.DailyFixSessionBoundary;
import com.simplematch.quickfixgateway.fix.FixSessionMessageSender;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.fix.QuickFixSessionMessageSender;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.transaction.support.TransactionTemplate;

/** Wires the QuickFIX gateway's runtime, messaging, and recovery components. */
@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableConfigurationProperties({
  GatewayFileProperties.class,
  GatewayRuntimeProperties.class,
  GatewayRiskClientProperties.class,
  GatewayWalProperties.class,
  GatewayMatchingEventProperties.class,
  GatewayIngressProperties.class,
  GatewayFixSecurityProperties.class,
  GatewayOperationsProperties.class
})
public class GatewayConfiguration {
  @Bean
  GatewayRuntime quickFixGatewayRuntime(
      EnvironmentProperties environmentProperties,
      GatewayFileProperties fileProperties,
      GatewayRuntimeProperties runtimeProperties) {
    final Path quickfixConfigPath = resolve(fileProperties.quickfixConfigPath());
    if (!Files.exists(quickfixConfigPath)) {
      throw new IllegalStateException("QuickFIX/J config not found: " + quickfixConfigPath);
    }

    return new GatewayRuntime(
        environmentProperties.environment(),
        quickfixConfigPath,
        runtimeProperties.ownerId());
  }

  @Bean
  Clock quickFixGatewayClock() {
    return Clock.systemUTC();
  }

  @Bean
  DurableIntentStore durableIntentStore(
      JdbcTemplate jdbc, TransactionTemplate transactions,
      GatewayIngressProperties ingressProperties,
      GatewayWalProperties walProperties) {
    return DurableIntentStore.builder(
            jdbc,
            transactions,
            ingressProperties.tradingDay(),
            VenueMic.parse(ingressProperties.venueMic()))
        .transactionTimeout(walProperties.transactionTimeout())
        .build();
  }

  @Bean
  DailyFixSessionBoundary dailyFixSessionBoundary(
      JdbcTemplate jdbc,
      TransactionTemplate transactions,
      GatewayIngressProperties ingressProperties,
      Clock clock) {
    return new DailyFixSessionBoundary(
        jdbc, transactions, ingressProperties.tradingDay(), clock);
  }

  @Bean
  FixSessionMessageSender fixSessionMessageSender() {
    return new QuickFixSessionMessageSender();
  }

  @Bean
  OrderSessionRegistry orderSessionRegistry() {
    return new OrderSessionRegistry();
  }

  private Path resolve(String rawPath) {
    final Path path = Path.of(rawPath);
    if (path.isAbsolute()) {
      return path.normalize();
    }

    Path current = Path.of("").toAbsolutePath().normalize();
    while (current != null) {
      if (Files.exists(current.resolve("settings.gradle.kts"))
          || Files.exists(current.resolve(".git"))) {
        return current.resolve(path).normalize();
      }
      current = current.getParent();
    }

    return Path.of("").toAbsolutePath().resolve(path).normalize();
  }
}
