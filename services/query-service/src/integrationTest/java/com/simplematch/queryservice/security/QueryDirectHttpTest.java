package com.simplematch.queryservice.security;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.queryservice.QueryServiceApplication;
import com.simplematch.queryservice.runtime.QueryProjectionApplicationService;
import com.simplematch.queryservice.store.QueryProjectionStore;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(
    classes = QueryServiceApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "spring.main.web-application-type=servlet",
      "server.address=127.0.0.1",
      "simplematch.query-service.rebuild.http-enabled=false",
      "SIMPLEMATCH_OTEL_ENABLED=true",
      "management.tracing.export.otlp.enabled=false",
      "management.tracing.sampling.probability=1.0"
    })
@ActiveProfiles("test")
@Import({QueryHttpSecurityIntegrationTest.DatabaseConfiguration.class,
    QueryDirectHttpTest.TraceConfiguration.class})
class QueryDirectHttpTest {
  private static final QuerySecurityFixtures FIXTURES = QueryAccountHttpFixtures.POLICY;
  private static final String ACCOUNT_X = QueryAccountHttpFixtures.X;
  @LocalServerPort private int port;
  @Autowired private InMemorySpanExporter spanExporter;
  @Autowired private ObjectProvider<SdkTracerProvider> tracerProvider;
  @Autowired private QueryProjectionApplicationService projections;
  @Autowired private QueryProjectionStore store;

  @DynamicPropertySource
  static void provisionPolicy(DynamicPropertyRegistry registry) {
    FIXTURES.register(registry);
  }

  @Test
  void disabledRebuildRetains404ThroughTheActualServletErrorDispatch() throws Exception {
    final HttpRequest request =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/internal/query/rebuild"))
            .timeout(Duration.ofSeconds(5))
            .header("X-SimpleMatch-Query-Token", FIXTURES.token("operations"))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build();
    try (HttpClient client = HttpClient.newHttpClient()) {
      assertThat(client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode())
          .isEqualTo(404);
    }
  }

  @Test
  void directRequestsStillRequireAuthenticationAndExplicitOperationsPermission() throws Exception {
    try (HttpClient client = HttpClient.newHttpClient()) {
      assertThat(client.send(freshness(null), HttpResponse.BodyHandlers.discarding()).statusCode())
          .isEqualTo(401);
      assertThat(
              client
                  .send(freshness("client-a"), HttpResponse.BodyHandlers.discarding())
                  .statusCode())
          .isEqualTo(403);
      final var allowed =
          client.send(freshness("operations"), HttpResponse.BodyHandlers.discarding());
      assertThat(allowed.statusCode()).isEqualTo(200);
      assertThat(allowed.headers().firstValue("Cache-Control").orElse("")).contains("no-store");
      assertThat(allowed.headers().firstValue("Set-Cookie")).isEmpty();
    }
  }

  @Test
  void nativeHttpTracingPreservesAuthorizedReadWithoutExportingIdentifiers() throws Exception {
    assertThat(tracerProvider.getIfAvailable()).isNotNull();
    assertThat(tracerProvider.getObject().forceFlush().join(5, TimeUnit.SECONDS)
        .isSuccess()).isTrue();
    spanExporter.reset();
    final String allowedTrace = "1234567890abcdef1234567890abcdef";
    final String deniedTrace = "abcdef1234567890abcdef1234567890";
    final String parent = "1234567890abcdef";
    final String deniedId = "a9876543-1234-4567-89ab-123456789012";
    store.resetForReplay();
    try (HttpClient client = HttpClient.newHttpClient()) {
      QueryAccountHttpFixtures.projectAccount(projections, ACCOUNT_X, 1000, 0);
      final var allowed = HttpRequest.newBuilder(
          URI.create("http://127.0.0.1:" + port + "/api/v1/accounts/" + ACCOUNT_X + "/summary"))
          .timeout(Duration.ofSeconds(5))
          .header("Authorization", "Bearer " + FIXTURES.token("client-a"))
          .header("traceparent", "00-" + allowedTrace + "-" + parent + "-01").GET().build();
      final var denied = HttpRequest.newBuilder(
          URI.create("http://127.0.0.1:" + port + "/api/v1/accounts/" + deniedId + "/summary"))
          .timeout(Duration.ofSeconds(5))
          .header("traceparent", "00-" + deniedTrace + "-" + parent + "-01").GET().build();
      assertThat(client.send(allowed, HttpResponse.BodyHandlers.discarding())
          .statusCode()).isEqualTo(200);
      assertThat(client.send(denied, HttpResponse.BodyHandlers.discarding())
          .statusCode()).isEqualTo(401);
    } finally {
      store.resetForReplay();
    }
    assertThat(tracerProvider.getObject().forceFlush().join(5, TimeUnit.SECONDS)
        .isSuccess()).isTrue();
    final var spans = spanExporter.getFinishedSpanItems();
    assertThat(spans.stream().filter(span -> span.getTraceId().equals(allowedTrace)).toList())
        .anySatisfy(span -> {
          assertThat(span.getKind().name()).isEqualTo("SERVER");
          assertThat(span.getName()).contains("/api/v1/accounts/{accountId}/summary");
          assertThat(span.getParentSpanId()).isEqualTo(parent);
        });
    assertThat(spans.stream().filter(span -> span.getTraceId().equals(deniedTrace)).toList())
        .anySatisfy(span -> {
          assertThat(span.getKind().name()).isEqualTo("SERVER");
          assertThat(span.getParentSpanId()).isEqualTo(parent);
        });
    assertThat(spans).allSatisfy(span -> {
      final String exported = span.getName() + span.getAttributes() + span.getEvents();
      assertThat(exported).doesNotContain(ACCOUNT_X, deniedId, FIXTURES.token("client-a"));
    });
  }

  @TestConfiguration(proxyBeanMethods = false)
  static class TraceConfiguration {
    @Bean
    InMemorySpanExporter spanExporter() {
      return InMemorySpanExporter.create();
    }
  }

  @Test
  void callerHeadersCannotTurnAnExternalErrorPathIntoTrustedErrorDispatch() throws Exception {
    final HttpRequest request =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/error"))
            .timeout(Duration.ofSeconds(5))
            .header("Authorization", "Bearer " + FIXTURES.token("operations"))
            .header("X-Dispatcher-Type", "ERROR")
            .GET()
            .build();
    try (HttpClient client = HttpClient.newHttpClient()) {
      assertThat(client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode())
          .isEqualTo(403);
    }
  }

  @Test
  void directMarketCallsAuthenticateBeforeSelectorValidationWithoutAccountGrants()
      throws Exception {
    final URI uri = URI.create("http://127.0.0.1:" + port + "/api/v1/market-reference/invalid-day/XTAI/2330");
    try (HttpClient client = HttpClient.newHttpClient()) {
      final var anonymous =
          HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).GET().build();
      assertThat(client.send(anonymous, HttpResponse.BodyHandlers.discarding()).statusCode())
          .isEqualTo(401);
      final var identified = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5))
          .header("Authorization", "Bearer " + FIXTURES.token("client-d")).GET().build();
      final var response = client.send(identified, HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).isEmpty();
      assertThat(response.headers().firstValue("Cache-Control").orElse("")).contains("no-store");
    }
  }

  private HttpRequest freshness(String alias) {
    final var request =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/api/v1/freshness"))
            .timeout(Duration.ofSeconds(5));
    if (alias != null) {
      request.header("Authorization", "Bearer " + FIXTURES.token(alias));
    }
    return request.GET().build();
  }
}
