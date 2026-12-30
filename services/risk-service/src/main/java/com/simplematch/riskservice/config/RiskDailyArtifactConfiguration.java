package com.simplematch.riskservice.config;

import com.simplematch.config.KafkaProperties;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.riskservice.admission.AdmissionJournalRepository;
import com.simplematch.riskservice.admission.RoutingPolicyResolver;
import com.simplematch.riskservice.admission.ArtifactRoutingPolicyResolver;
import com.simplematch.riskservice.admission.MatchingBarrierOutboxFactory;
import com.simplematch.riskservice.admission.TradingSessionBarrierService;
import com.simplematch.riskservice.operations.OperationalIdentity;
import com.simplematch.riskservice.operations.OperationalStatusProvider;
import com.simplematch.riskservice.outbox.OutboxRepository;
import java.time.Clock;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ResourceLoader;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Wires Risk Admission to its one verified final daily artifact with no Market Reference consumer.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({
  MarketReferenceArtifactProperties.class,
  RiskMatchingTopologyProperties.class
})
public class RiskDailyArtifactConfiguration {
  /**
   * Loads and verifies the exact mounted artifact bytes before the application can report ready.
   */
  @Bean
  VerifiedMarketReferenceArtifact verifiedMarketReferenceArtifact(
      MarketReferenceArtifactProperties properties,
      ResourceLoader resourceLoader,
      RiskMatchingTopologyProperties topology) {
    return new MarketReferenceArtifactLoader(resourceLoader)
        .load(properties, topology.topologyProfile());
  }

  /** Resolves every new admission from the immutable artifact loaded at startup. */
  @Bean
  RoutingPolicyResolver admissionRoutingPolicyResolver(
      VerifiedMarketReferenceArtifact artifact) {
    return new ArtifactRoutingPolicyResolver(artifact);
  }

  /** Creates the live Risk identity source consumed by Gateway operational coordination. */
  @Bean
  OperationalStatusProvider riskOperationalStatusProvider(
      VerifiedMarketReferenceArtifact artifact,
      MarketReferenceArtifactProperties properties,
      TradingSessionBarrierService barriers,
      Clock riskServiceClock) {
    final String tradingDay = artifact.identity().tradingDay().toString();
    final OperationalIdentity identity =
        new OperationalIdentity(
            tradingDay + "-regular",
            new OperationalIdentity.ArtifactDescriptor(
                "market-reference-" + tradingDay, artifact.identity().contentSha256()),
            1,
            1,
            artifact.artifact().routingPolicy().algorithmVersion(),
            properties.matchingImageDigest());
    return new OperationalStatusProvider(
        identity, riskServiceClock, barriers::isActiveSessionClosed);
  }

  /** Creates the deterministic barrier records for the same artifact that Admission resolves. */
  @Bean
  MatchingBarrierOutboxFactory matchingBarrierOutboxFactory(
      KafkaProperties kafkaProperties,
      VerifiedMarketReferenceArtifact artifact,
      MarketReferenceArtifactProperties properties,
      Clock riskServiceClock) {
    return new MatchingBarrierOutboxFactory(
        kafkaProperties.topics().matchingCommands(),
        artifact,
        properties.matchingImageDigest(),
        riskServiceClock);
  }

  /** Makes Open and Close Barrier publication available to Gateway operational coordination. */
  @Bean
  TradingSessionBarrierService tradingSessionBarrierService(
      MatchingBarrierOutboxFactory barriers,
      OutboxRepository outbox,
      AdmissionJournalRepository journal,
      TransactionTemplate riskTransactionTemplate) {
    return new TradingSessionBarrierService(
        barriers, outbox, journal::hasPendingAdmissions, riskTransactionTemplate);
  }

  /** Publishes the initial daily Open Barriers idempotently through Risk's outbox on startup. */
  @Bean
  @ConditionalOnProperty(
      name = "simplematch.risk-service.market-reference.publish-open-barriers-on-startup",
      havingValue = "true",
      matchIfMissing = true)
  ApplicationRunner initialOpenBarrierPublisher(
      TradingSessionBarrierService barriers,
      VerifiedMarketReferenceArtifact artifact) {
    final String tradingSessionId = artifact.identity().tradingDay() + "-regular";
    return args -> barriers.publishOpenBarriers(tradingSessionId);
  }

  /** Exposes the identity that Risk has verified for Gateway readiness composition. */
  @Bean("riskMarketReferenceArtifactReadyHealthIndicator")
  HealthIndicator riskMarketReferenceArtifactReadyHealthIndicator(
      VerifiedMarketReferenceArtifact artifact) {
    return () ->
        Health.up()
            .withDetail("tradingDay", artifact.identity().tradingDay().toString())
            .withDetail("contentSha256", artifact.identity().contentSha256())
            .withDetail(
                "routingAlgorithmVersion", artifact.artifact().routingPolicy().algorithmVersion())
            .build();
  }
}
