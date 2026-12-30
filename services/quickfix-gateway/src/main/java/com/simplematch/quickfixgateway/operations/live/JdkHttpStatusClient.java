package com.simplematch.quickfixgateway.operations.live;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** JDK HTTP adapter with a strict response deadline and fail-closed JSON parsing. */
public final class JdkHttpStatusClient implements StatusDocumentClient {
  private static final int MAX_RESPONSE_BYTES = 1_048_576;
  private final HttpClient httpClient;
  private final JsonMapper jsonMapper;
  private final Duration requestTimeout;

  /** Creates the bounded internal status client. */
  public JdkHttpStatusClient(
      HttpClient httpClient, JsonMapper jsonMapper, Duration requestTimeout) {
    this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
    this.jsonMapper = Objects.requireNonNull(jsonMapper, "jsonMapper");
    this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
  }

  @Override
  public JsonNode read(String endpoint) {
    final HttpRequest request =
        HttpRequest.newBuilder(URI.create(endpoint)).timeout(requestTimeout).GET().build();
    try {
      final HttpResponse<InputStream> response =
          httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());
      try (InputStream body = response.body()) {
        if (response.statusCode() != 200) {
          throw new IllegalStateException(
              "Status endpoint returned HTTP " + response.statusCode() + ". endpoint=" + endpoint);
        }
        final byte[] bytes = body.readNBytes(MAX_RESPONSE_BYTES + 1);
        if (bytes.length > MAX_RESPONSE_BYTES) {
          throw new IllegalStateException(
              "Status response exceeded " + MAX_RESPONSE_BYTES + " bytes. endpoint=" + endpoint);
        }
        return parse(new String(bytes, StandardCharsets.UTF_8), endpoint);
      }
    } catch (InterruptedException failure) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "Status request was interrupted. endpoint=" + endpoint, failure);
    } catch (IOException failure) {
      throw new IllegalStateException("Status request failed. endpoint=" + endpoint, failure);
    }
  }

  private JsonNode parse(String body, String endpoint) {
    try {
      final JsonNode document = jsonMapper.readTree(body);
      if (!document.isObject()) {
        throw new IllegalStateException(
            "Status document must be a JSON object. endpoint=" + endpoint);
      }
      return document;
    } catch (JacksonException failure) {
      throw new IllegalStateException(
          "Status document contains invalid JSON. endpoint=" + endpoint, failure);
    }
  }
}
