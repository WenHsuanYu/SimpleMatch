package com.simplematch.quickfixgateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "simplematch.quickfix-gateway.acceptor-enabled=false",
      "simplematch.quickfix-gateway.data-plane-enabled=false",
      "simplematch.quickfix-gateway.replay-enabled=false",
      "simplematch.quickfix-gateway.operations.monitor-enabled=false",
      "simplematch.quickfix-gateway.operations.http-enabled=true",
      "simplematch.quickfix-gateway.operations.operator-token=operator-token",
      "spring.flyway.enabled=false",
      "spring.kafka.listener.auto-startup=false",
      "management.health.db.enabled=false",
      "server.error.include-message=always"
    })
@ActiveProfiles("test")
class QuickFixGatewayOperationalHttpErrorTransportTest {
  private static final String TOKEN_HEADER = "X-SimpleMatch-Operator-Token";
  private static final String TEST_TOKEN = "operator-token";

  private final HttpClient client = HttpClient.newHttpClient();
  private final JsonMapper json = new JsonMapper();

  @LocalServerPort private int port;

  @DisplayName("HTTP 401 does not expose operator credentials or exception reasons")
  @Test
  void unauthorizedResponsesPreserveReasonAndHideCredentials() throws Exception {
    final HttpResponse<String> missing = getStatus(null);
    final HttpResponse<String> incorrect = getStatus("wrong");

    assertError(missing, HttpURLConnection.HTTP_UNAUTHORIZED, "/operations/status");
    assertError(incorrect, HttpURLConnection.HTTP_UNAUTHORIZED, "/operations/status");
    assertThat(missing.body()).doesNotContain(TEST_TOKEN);
    assertThat(incorrect.body()).doesNotContain(TEST_TOKEN);
  }

  @DisplayName("HTTP 400 retains its status and hides exception reasons")
  @Test
  void unsupportedOperationPreservesReasonAndAuthorizationOrder() throws Exception {
    final HttpResponse<String> unsupported = postOperation(TEST_TOKEN);
    assertError(unsupported, HttpURLConnection.HTTP_BAD_REQUEST, "/operations/restart-process");

    final HttpResponse<String> unauthorized = postOperation("wrong");
    assertError(
        unauthorized, HttpURLConnection.HTTP_UNAUTHORIZED, "/operations/restart-process");
  }

  private void assertError(HttpResponse<String> response, int status, String path)
      throws Exception {
    assertThat(response.statusCode()).withFailMessage(response.body()).isEqualTo(status);
    assertThat(response.headers().firstValue("content-type").orElse(""))
        .contains("application/json");
    final var body = json.readTree(response.body());
    assertThat(body.get("status").asInt()).isEqualTo(status);
    assertThat(body.get("path").asString()).isEqualTo(path);
    assertThat(body.has("message")).isFalse();
    assertThat(body.has("detail")).isFalse();
    assertThat(response.body())
        .doesNotContain("Operator token is invalid", "operator token is invalid")
        .doesNotContain("Gateway does not support operation", "unsupported Gateway operation");
  }

  private HttpResponse<String> getStatus(String token) throws Exception {
    final HttpRequest.Builder request =
        HttpRequest.newBuilder(URI.create(baseUrl() + "/operations/status"))
            .header("Accept", "application/json")
            .GET();
    if (token != null) {
      request.header(TOKEN_HEADER, token);
    }
    return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  private HttpResponse<String> postOperation(String token) throws Exception {
    final HttpRequest request =
        HttpRequest.newBuilder(URI.create(baseUrl() + "/operations/restart-process"))
            .header("Accept", "application/json")
            .header("Content-Type", "application/json")
            .header(TOKEN_HEADER, token)
            .POST(HttpRequest.BodyPublishers.ofString("{\"actor\":\"ops\",\"reason\":\"test\"}"))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private String baseUrl() {
    return "http://localhost:" + port;
  }
}
