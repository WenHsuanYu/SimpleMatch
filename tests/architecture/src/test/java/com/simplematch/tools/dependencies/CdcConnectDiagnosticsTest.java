package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Verifies safe REST failure classification without starting Kafka or Connect processes. */
final class CdcConnectDiagnosticsTest {
  @Test
  void strictStatusPreservesHttpCategoryWithoutLeakingErrorBody() throws Exception {
    final var server = server("/connectors/demo/status", 409, "sensitive-value");
    try {
      final var client = new CdcConnect(address(server));
      final IOException failure =
          assertThrows(IOException.class, () -> client.statusStrict("demo"));
      assertEquals("Connect request failed with HTTP 409.", failure.getMessage());
      assertFalse(failure.getMessage().contains("sensitive-value"));
      assertTrue(client.status("demo").isEmpty());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void offsetsHttpFailuresAreDistinguishableFromSuccessfulEmptyOffsets() throws Exception {
    final var unavailable = server("/connectors/demo/offsets", 503, "private-body");
    try {
      final IOException failure = assertThrows(IOException.class,
          () -> new CdcConnect(address(unavailable)).offsets("demo"));
      assertEquals("Connect request failed with HTTP 503.", failure.getMessage());
      assertFalse(failure.getMessage().contains("private-body"));
    } finally {
      unavailable.stop(0);
    }

    final var ready = server("/connectors/demo/offsets", 200, "{\"offsets\":[]}");
    try {
      assertEquals(0, new CdcConnect(address(ready)).offsets("demo").size());
    } finally {
      ready.stop(0);
    }
  }

  private static HttpServer server(String path, int status, String body) throws IOException {
    final var server =
        HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(path, exchange -> {
      final byte[] response = body.getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(status, response.length);
      try (var output = exchange.getResponseBody()) {
        output.write(response);
      }
    });
    server.start();
    return server;
  }

  private static String address(HttpServer server) {
    return "http://127.0.0.1:" + server.getAddress().getPort();
  }
}
