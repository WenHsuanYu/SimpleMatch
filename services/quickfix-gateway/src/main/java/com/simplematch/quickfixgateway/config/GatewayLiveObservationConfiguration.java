package com.simplematch.quickfixgateway.config;

import com.simplematch.config.EnvironmentProperties;
import com.simplematch.config.KafkaProperties;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatus;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.matching.MatchingEventConsumerStatus;
import com.simplematch.quickfixgateway.operations.DeadlineObservationCollector;
import com.simplematch.quickfixgateway.operations.GatewayOperationalController;
import com.simplematch.quickfixgateway.operations.LiveObservationReporter;
import com.simplematch.quickfixgateway.operations.ObservationCollector;
import com.simplematch.quickfixgateway.operations.live.AdminKafkaAdmissionClient;
import com.simplematch.quickfixgateway.operations.live.JdkHttpStatusClient;
import com.simplematch.quickfixgateway.operations.live.KafkaAdmissionClient;
import com.simplematch.quickfixgateway.operations.live.KafkaCommittedVisibleBacklogReader;
import com.simplematch.quickfixgateway.operations.live.LiveObservationCollector;
import com.simplematch.quickfixgateway.operations.live.LiveStatusClient;
import com.simplematch.quickfixgateway.operations.live.StatusDocumentClient;
import io.micrometer.context.ContextExecutorService;
import io.micrometer.context.ContextSnapshotFactory;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.json.JsonMapper;

/** Wires production live observation without exposing HTTP or Kafka types to domain policy. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(GatewayLiveObservationProperties.class)
@ConditionalOnProperty(
    name = "simplematch.quickfix-gateway.live-observation.enabled",
    havingValue = "true")
public class GatewayLiveObservationConfiguration {
  private final GatewayLiveObservationProperties properties;
  private final MatchingTopologyProfile profile;
  private final KafkaProperties kafkaProperties;
  private final EnvironmentProperties environmentProperties;

  /** Creates live-observation wiring bound to the selected topology and environment policy. */
  public GatewayLiveObservationConfiguration(
      GatewayLiveObservationProperties properties,
      MatchingTopologyProfile profile,
      KafkaProperties kafkaProperties,
      EnvironmentProperties environmentProperties) {
    this.properties = properties;
    this.profile = profile;
    this.kafkaProperties = kafkaProperties;
    this.environmentProperties = environmentProperties;
  }

  /** Creates the bounded internal HTTP transport. */
  @Bean(destroyMethod = "close")
  HttpClient gatewayLiveObservationHttpClient() {
    return HttpClient.newBuilder().connectTimeout(properties.requestTimeout()).build();
  }

  /** Creates a fail-closed document client using Boot's JSON mapper. */
  @Bean
  StatusDocumentClient gatewayStatusDocumentClient(
      HttpClient gatewayLiveObservationHttpClient, JsonMapper jsonMapper) {
    return new JdkHttpStatusClient(
        gatewayLiveObservationHttpClient, jsonMapper, properties.requestTimeout());
  }

  /** Creates task-per-request concurrency bounded by the collector's total deadline. */
  @Bean(destroyMethod = "close")
  ExecutorService gatewayLiveObservationExecutor() {
    final ContextSnapshotFactory snapshots = ContextSnapshotFactory.builder().build();
    return ContextExecutorService.wrap(
        Executors.newVirtualThreadPerTaskExecutor(), snapshots::captureAll);
  }

  /** Exposes Gateway's own critical consumer status supplier for live observation. */
  @Bean("quickFixLiveConsumerStatus")
  Supplier<CriticalConsumerOperationalStatus> quickFixLiveConsumerStatus(
      CriticalConsumerOperationalStatusProvider quickFixCriticalConsumerOperationalStatusProvider,
      MatchingEventConsumerStatus quickFixFinalMatchingEventStatus) {
    return () ->
        quickFixCriticalConsumerOperationalStatusProvider.current(
            quickFixFinalMatchingEventStatus::oldestUnprocessedAgeMillis);
  }

  /** Creates the internal HTTP normalization adapter. */
  @Bean
  LiveStatusClient gatewayLiveStatusClient(
      StatusDocumentClient documents,
      @Qualifier("quickFixLiveConsumerStatus")
          Supplier<CriticalConsumerOperationalStatus> quickfixStatus,
      ExecutorService gatewayLiveObservationExecutor,
      KafkaCommittedVisibleBacklogReader gatewayCommittedVisibleBacklogReader) {
    return LiveStatusClient.builder(
            documents,
            properties.endpoints(),
            quickfixStatus,
            gatewayCommittedVisibleBacklogReader)
        .profile(profile)
        .executor(gatewayLiveObservationExecutor)
        .build();
  }

  /** Creates the independent read-committed observer; it never joins or commits consumer groups. */
  @Bean(destroyMethod = "close")
  KafkaCommittedVisibleBacklogReader gatewayCommittedVisibleBacklogReader(
      Admin gatewayAdmissionKafkaAdmin,
      org.springframework.boot.kafka.autoconfigure.KafkaProperties bootKafka) {
    return new KafkaCommittedVisibleBacklogReader(
        gatewayAdmissionKafkaAdmin,
        KafkaConfigBuilder.of(bootKafka).consumer().build(),
        new KafkaCommittedVisibleBacklogReader.TopicTarget(
            kafkaProperties.topics().matchingEvents(), profile.partitionCount()),
        properties.requestTimeout());
  }

  /** Creates a dedicated Kafka Admin connection for admission observation. */
  @Bean(destroyMethod = "close")
  Admin gatewayAdmissionKafkaAdmin(
      org.springframework.boot.kafka.autoconfigure.KafkaProperties bootKafka) {
    final var adminConfig = new HashMap<>(KafkaConfigBuilder.of(bootKafka).admin().build());
    adminConfig.put(AdminClientConfig.CLIENT_ID_CONFIG, "quickfix-gateway-admission-observer");
    return Admin.create(adminConfig);
  }

  /** Creates the Kafka topology and durable-progress adapter. */
  @Bean
  KafkaAdmissionClient kafkaAdmissionClient(
      Admin gatewayAdmissionKafkaAdmin, Clock quickFixGatewayClock) {
    return new AdminKafkaAdmissionClient(
        gatewayAdmissionKafkaAdmin,
        new AdminKafkaAdmissionClient.ExpectedTopics(
            kafkaProperties.topics().matchingCommands(),
            kafkaProperties.topics().matchingEvents(),
            profile),
        properties.requestTimeout(),
        quickFixGatewayClock);
  }

  /** Creates the all-or-nothing production observation collector. */
  @Bean
  ObservationCollector tradingSystemObservationCollector(
      LiveStatusClient statusClient,
      KafkaAdmissionClient kafkaClient,
      GatewayOperationsProperties operationsProperties,
      ExecutorService gatewayLiveObservationExecutor) {
    final Duration staleStatusAfter = operationsProperties.admission().staleStatusAfter();
    if ("local".equals(environmentProperties.environment())) {
      GatewayOperationalController.validateLocalObservationTiming(
          properties.collectionTimeout(), Duration.ofMillis(properties.intervalMillis()),
          properties.requestTimeout(), staleStatusAfter);
    } else if (properties.collectionTimeout().compareTo(staleStatusAfter) >= 0) {
      throw new IllegalArgumentException(
          "live observation collection timeout must be shorter than stale-status-after");
    }
    return new DeadlineObservationCollector(
        new LiveObservationCollector(
            statusClient, kafkaClient, gatewayLiveObservationExecutor),
        gatewayLiveObservationExecutor,
        properties.collectionTimeout());
  }

  /** Publishes complete observations on the bounded scheduler. */
  @Bean
  LiveObservationReporter gatewayLiveObservationReporter(
      ObservationCollector collector, GatewayOperationalController controller,
      LiveStatusClient statusClient) {
    return new LiveObservationReporter(
        collector, controller, () -> Optional.of(statusClient.riskStatus()));
  }
}
