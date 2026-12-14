package com.simplematch.riskservice;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;

/** Verifies the real Risk Actuator scrape path independently of Prometheus deployment. */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "simplematch.risk-service.grpc.enabled=false",
      "simplematch.risk-service.scheduling-enabled=false",
      "simplematch.risk-service.market-reference.artifact-location="
          + "classpath:/market-reference/market_reference_local.json",
      "simplematch.risk-service.market-reference.checksum-location="
          + "classpath:/market-reference/market_reference_local.sha256",
      "simplematch.risk-service.market-reference.trading-day=2026-08-11",
      "simplematch.risk-service.market-reference.matching-image-digest=sha256:"
          + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
          + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      "simplematch.postgres.dsn=postgresql://configuration.invalid:5432/risk",
      "spring.kafka.listener.auto-startup=false",
      "management.health.db.enabled=false"
    })
@ActiveProfiles("test")
class RiskPrometheusEndpointTest {
  @LocalServerPort private int port;

  @Test
  void riskExposesPrometheusAtTheActuatorManagementPath() throws Exception {
    final HttpRequest request = HttpRequest.newBuilder(
        URI.create("http://localhost:" + port + "/actuator/prometheus")).GET().build();
    final HttpResponse<String> response = HttpClient.newHttpClient()
        .send(request, HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode())
        .withFailMessage("Risk Prometheus response: %s", response.body())
        .isEqualTo(HttpURLConnection.HTTP_OK);
    assertThat(response.body()).contains("jvm_memory_used_bytes");
  }
}
