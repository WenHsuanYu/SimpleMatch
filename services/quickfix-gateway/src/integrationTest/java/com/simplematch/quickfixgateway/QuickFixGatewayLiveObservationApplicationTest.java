package com.simplematch.quickfixgateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.simplematch.config.EnvironmentProperties;
import com.simplematch.config.KafkaProperties;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.config.GatewayLiveObservationProperties;
import com.simplematch.quickfixgateway.config.GatewayLiveObservationConfiguration;
import com.simplematch.quickfixgateway.config.GatewayOperationsProperties;
import com.simplematch.quickfixgateway.matching.MatchingEventConsumerStatus;
import com.simplematch.quickfixgateway.operations.DeadlineObservationCollector;
import com.simplematch.quickfixgateway.operations.LiveObservationReporter;
import com.simplematch.quickfixgateway.operations.GatewayOperationalController;
import com.simplematch.quickfixgateway.operations.ObservationCollector;
import com.simplematch.quickfixgateway.operations.live.JdkHttpStatusClient;
import com.simplematch.quickfixgateway.operations.live.StatusDocumentClient;
import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.json.JsonMapper;

/** Exercises live adapter composition without starting Kafka polling or the delivery data plane. */
@SpringBootTest(
    properties = {
      "spring.datasource.url=jdbc:postgresql://configuration.invalid:5432/quickfix_gateway",
      "simplematch.quickfix-gateway.acceptor-enabled=false",
      "simplematch.quickfix-gateway.data-plane-enabled=false",
      "simplematch.quickfix-gateway.replay-enabled=false",
      "simplematch.quickfix-gateway.live-observation.enabled=true",
      "simplematch.quickfix-gateway.operations.monitor.enabled=false",
      "spring.flyway.enabled=false",
      "spring.kafka.listener.auto-startup=false",
      "spring.main.web-application-type=none"
    })
@ActiveProfiles("test")
@MockitoBean(name = "gatewayAdmissionKafkaAdmin", types = Admin.class)
@MockitoBean(
    types = {
      LiveObservationReporter.class,
      CriticalConsumerOperationalStatusProvider.class,
      MatchingEventConsumerStatus.class
    })
class QuickFixGatewayLiveObservationApplicationTest {
  private final ApplicationContext context;
  private final GatewayLiveObservationProperties liveProperties;
  private final StatusDocumentClient documents;
  private final ObservationCollector collector;

  @Autowired
  QuickFixGatewayLiveObservationApplicationTest(
      ApplicationContext context,
      GatewayLiveObservationProperties liveProperties,
      StatusDocumentClient documents,
      ObservationCollector collector) {
    this.context = context;
    this.liveProperties = liveProperties;
    this.documents = documents;
    this.collector = collector;
  }

  @Test
  void startsLiveAdaptersAndRejectsMalformedStatusDocuments() throws Exception {
    assertThat(liveProperties.enabled()).isTrue();
    assertThat(documents).isInstanceOf(JdkHttpStatusClient.class);
    assertThat(collector).isInstanceOf(DeadlineObservationCollector.class);
    assertThat(context.getBean(GatewayOperationsProperties.class).admission().staleStatusAfter())
        .isEqualTo(Duration.ofSeconds(5));
    final var server = HttpServer.create(
        new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    try {
      server.createContext("/", exchange -> {
        final byte[] body = "{} {}".getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, body.length);
        try (var output = exchange.getResponseBody()) {
          output.write(body);
        }
      });
      server.start();
      final String endpoint = new URI("http", null, server.getAddress().getHostString(),
          server.getAddress().getPort(), "/", null, null).toString();
      assertThatThrownBy(() -> documents.read(endpoint))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("invalid JSON");
    } finally {
      server.stop(0);
    }
  }

  @ParameterizedTest
  @MethodSource("timingCases")
  void liveCollectorRejectsIncompatibleTiming(TimingCase timing) {
    new ApplicationContextRunner()
        .withUserConfiguration(GatewayLiveObservationConfiguration.class,
            TimingPropertiesConfiguration.class)
        .withPropertyValues(
            "simplematch.quickfix-gateway.live-observation.enabled=true",
            "simplematch.quickfix-gateway.live-observation.collection-timeout="
                + timing.collection(),
            "simplematch.quickfix-gateway.live-observation.interval-millis=" + timing.interval(),
            "simplematch.quickfix-gateway.live-observation.request-timeout=" + timing.request(),
            "simplematch.quickfix-gateway.operations.admission.stale-status-after="
                + timing.freshness())
        .withBean("bootKafkaProperties",
            org.springframework.boot.kafka.autoconfigure.KafkaProperties.class,
            () -> {
              final var properties =
                  new org.springframework.boot.kafka.autoconfigure.KafkaProperties();
              properties.setBootstrapServers(java.util.List.of("127.0.0.1:1"));
              return properties;
            })
        .withBean(KafkaProperties.class, () -> context.getBean(KafkaProperties.class))
        .withBean(JsonMapper.class, () -> context.getBean(JsonMapper.class))
        .withBean(EnvironmentProperties.class, () -> new EnvironmentProperties(timing.environment()))
        .withBean(MatchingTopologyProfile.class, () -> MatchingTopologyProfile.FIVE_PARTITIONS)
        .withBean(Clock.class, Clock::systemUTC)
        .withBean(CriticalConsumerOperationalStatusProvider.class,
            () -> mock(CriticalConsumerOperationalStatusProvider.class))
        .withBean(MatchingEventConsumerStatus.class,
            () -> mock(MatchingEventConsumerStatus.class))
        .withBean(GatewayOperationalController.class,
            () -> mock(GatewayOperationalController.class))
        .run(candidate -> {
          if (timing.accepted()) {
            assertThat(candidate).hasSingleBean(ObservationCollector.class);
            assertThat(candidate.getBean(GatewayOperationsProperties.class)
                .admission().staleStatusAfter())
                .isEqualTo(DurationStyle.detectAndParse(timing.freshness()));
            assertThat(candidate.getBean(GatewayLiveObservationProperties.class).requestTimeout())
                .isEqualTo(DurationStyle.detectAndParse(timing.request()));
          } else {
            assertThat(candidate).hasFailed();
            assertThat(candidate.getStartupFailure())
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasStackTraceContaining("local".equals(timing.environment())
                    ? "must fit within admission deadlines"
                    : "must be shorter than stale-status-after");
          }
        });
  }

  private record TimingCase(
      String environment,
      String collection,
      long interval,
      String request,
      String freshness,
      boolean accepted) {}

  private static Stream<TimingCase> timingCases() {
    return Stream.of(
        new TimingCase("local", "3s", 1000, "1s", "8s", true),
        new TimingCase("local", "3s", 500, "1s", "8s", true),
        new TimingCase("local", "3400ms", 1000, "1s", "8s", false),
        new TimingCase("local", "3200ms", 1000, "3s", "8s", false),
        new TimingCase("local", "3250ms", 1000, "1s", "8s", false),
        new TimingCase("local", "3s", 1000, "1s", "7s", false),
        new TimingCase("local", "3500ms", 1000, "1s", "8s", false),
        new TimingCase("local", "3500ms", 1000, "1s", "10s", false),
        new TimingCase("local", "4s", 1000, "1s", "10s", false),
        new TimingCase("local", "5500ms", 1000, "1s", "13s", false),
        new TimingCase("production", "3s", 1000, "1s", "5s", true),
        new TimingCase("production", "5s", 1000, "1s", "5s", false));
  }

  @TestConfiguration(proxyBeanMethods = false)
  @EnableConfigurationProperties(GatewayOperationsProperties.class)
  static class TimingPropertiesConfiguration {}
}
