package com.simplematch.accountservice;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.EnvironmentProperties;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "simplematch.postgres.dsn=postgresql://configuration.invalid:5432/account",
      "simplematch.account-service.grpc.enabled=false",
      "spring.flyway.enabled=false"
    })
@ActiveProfiles("local")
class AccountServiceLocalProfileApplicationTest {
  @Autowired private EnvironmentProperties environmentProperties;
  @LocalServerPort private int port;

  @Test
  void startsWithTheLocalProfile() {
    assertThat(environmentProperties.environment()).isEqualTo("local");
  }

  @Test
  void exposesNativePrometheusScrape() throws Exception {
    final var request = HttpRequest.newBuilder(
        URI.create("http://localhost:" + port + "/actuator/prometheus"))
        .timeout(Duration.ofSeconds(5)).GET().build();
    try (var http = HttpClient.newHttpClient()) {
      final var response = http.send(request, HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).isEqualTo(HttpURLConnection.HTTP_OK);
      assertThat(response.body()).contains("jvm_memory_used_bytes");
    }
  }
}
