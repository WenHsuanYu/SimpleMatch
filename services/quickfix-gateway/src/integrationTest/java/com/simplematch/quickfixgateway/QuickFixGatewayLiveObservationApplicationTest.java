package com.simplematch.quickfixgateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.config.EnvironmentProperties;
import com.simplematch.config.KafkaProperties;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.config.GatewayLiveObservationProperties;
import com.simplematch.quickfixgateway.config.QuickFixGatewayLiveObservationConfiguration;
import com.simplematch.quickfixgateway.config.QuickFixGatewayOperationsProperties;
import com.simplematch.quickfixgateway.matching.QuickFixFinalMatchingEventStatus;
import com.simplematch.quickfixgateway.operations.DeadlineTradingSystemObservationCollector;
import com.simplematch.quickfixgateway.operations.GatewayLiveObservationReporter;
import com.simplematch.quickfixgateway.operations.GatewayOperationalController;
import com.simplematch.quickfixgateway.operations.TradingSystemObservationCollector;
import com.simplematch.quickfixgateway.operations.live.JdkStatusDocumentClient;
import com.simplematch.quickfixgateway.operations.live.StatusDocumentClient;
import java.time.Clock;
import java.time.Duration;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/** Exercises live adapter composition without starting Kafka polling or the delivery data plane. */
@SpringBootTest(
    properties = {
      "simplematch.postgres.dsn=postgresql://configuration.invalid:5432/quickfix_gateway",
      "simplematch.quickfix-gateway.acceptor-enabled=false",
      "simplematch.quickfix-gateway.data-plane-enabled=false",
      "simplematch.quickfix-gateway.replay-enabled=false",
      "simplematch.quickfix-gateway.live-observation.enabled=true",
      "simplematch.quickfix-gateway.operations.monitor-enabled=false",
      "spring.flyway.enabled=false",
      "spring.kafka.listener.auto-startup=false",
      "spring.main.web-application-type=none"
    })
@ActiveProfiles("test")
@MockitoBean(name = "gatewayAdmissionKafkaAdmin", types = Admin.class)
@MockitoBean(
    types = {
      GatewayLiveObservationReporter.class,
      CriticalConsumerOperationalStatusProvider.class,
      QuickFixFinalMatchingEventStatus.class
    })
class QuickFixGatewayLiveObservationApplicationTest {
  @Autowired private ApplicationContext context;

  @Autowired private GatewayLiveObservationProperties liveProperties;

  @Autowired private StatusDocumentClient documents;

  @Autowired private TradingSystemObservationCollector collector;

  @Test
  void startsLiveAdaptersWithoutFrameworkJacksonTwoMapper() {
    assertThat(liveProperties.enabled()).isTrue();
    assertThat(documents).isInstanceOf(JdkStatusDocumentClient.class);
    assertThat(collector).isInstanceOf(DeadlineTradingSystemObservationCollector.class);
    assertThat(context.getBeansOfType(ObjectMapper.class)).isEmpty();
    assertThat(context.getBean(QuickFixGatewayOperationsProperties.class).staleStatusAfter())
        .isEqualTo(Duration.ofSeconds(5));
  }

  @ParameterizedTest
  @CsvSource({
      "local, 3s, 1000, 1s, 8s, true",
      "local, 3s, 500, 1s, 8s, true",
      "local, 3400ms, 1000, 1s, 8s, false",
      "local, 3200ms, 1000, 3s, 8s, false",
      "local, 3250ms, 1000, 1s, 8s, false",
      "local, 3s, 1000, 1s, 7s, false",
      "local, 3500ms, 1000, 1s, 8s, false",
      "local, 3500ms, 1000, 1s, 10s, false",
      "local, 4s, 1000, 1s, 10s, false",
      "local, 5500ms, 1000, 1s, 13s, false",
      "production, 3s, 1000, 1s, 5s, true",
      "production, 5s, 1000, 1s, 5s, false"
  })
  void liveCollectorRejectsIncompatibleTiming(
      String environment, String collection, long interval, String request,
      String freshness, boolean accepted) {
    new ApplicationContextRunner()
        .withUserConfiguration(QuickFixGatewayLiveObservationConfiguration.class,
            TimingPropertiesConfiguration.class)
        .withPropertyValues(
            "simplematch.quickfix-gateway.live-observation.enabled=true",
            "simplematch.quickfix-gateway.live-observation.collection-timeout=" + collection,
            "simplematch.quickfix-gateway.live-observation.interval-millis=" + interval,
            "simplematch.quickfix-gateway.live-observation.request-timeout=" + request,
            "simplematch.quickfix-gateway.operations.stale-status-after=" + freshness)
        .withBean("bootKafkaProperties",
            org.springframework.boot.kafka.autoconfigure.KafkaProperties.class,
            () -> {
              final var properties =
                  new org.springframework.boot.kafka.autoconfigure.KafkaProperties();
              properties.setBootstrapServers(java.util.List.of("127.0.0.1:1"));
              return properties;
            })
        .withBean(KafkaProperties.class, () -> context.getBean(KafkaProperties.class))
        .withBean(EnvironmentProperties.class, () -> new EnvironmentProperties(environment))
        .withBean(MatchingTopologyProfile.class, () -> MatchingTopologyProfile.LOCAL_5_400)
        .withBean(Clock.class, Clock::systemUTC)
        .withBean(CriticalConsumerOperationalStatusProvider.class,
            () -> mock(CriticalConsumerOperationalStatusProvider.class))
        .withBean(QuickFixFinalMatchingEventStatus.class,
            () -> mock(QuickFixFinalMatchingEventStatus.class))
        .withBean(GatewayOperationalController.class,
            () -> mock(GatewayOperationalController.class))
        .run(candidate -> {
          if (accepted) {
            assertThat(candidate).hasSingleBean(TradingSystemObservationCollector.class);
            assertThat(candidate.getBean(QuickFixGatewayOperationsProperties.class)
                .staleStatusAfter()).isEqualTo(DurationStyle.detectAndParse(freshness));
            assertThat(candidate.getBean(GatewayLiveObservationProperties.class).requestTimeout())
                .isEqualTo(DurationStyle.detectAndParse(request));
          } else {
            assertThat(candidate).hasFailed();
            assertThat(candidate.getStartupFailure())
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasStackTraceContaining("local".equals(environment)
                    ? "must fit within admission deadlines"
                    : "must be shorter than stale-status-after");
          }
        });
  }

  @TestConfiguration(proxyBeanMethods = false)
  @EnableConfigurationProperties(QuickFixGatewayOperationsProperties.class)
  static class TimingPropertiesConfiguration {}
}
