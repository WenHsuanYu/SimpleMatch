package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Real authenticated TLS wire contract for the Local Unified Market Data server. */
class UnifiedMarketDataGrpcServerTest {
  @Test
  @Timeout(90)
  void optedInTelemetryObservesAuthenticatedSnapshotAndCloses(@TempDir Path directory)
      throws Exception {
    final var snapshot = MarketDataSnapshot.newBuilder().setSchemaVersion(1)
        .setIsSnapshot(true).setTradingSessionId("2026-12-01-regular")
        .setVenueMic("XTAI").setSymbol("2330").setInstrumentSequence(3).build();
    final var serverIdentity = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
    final var clientIdentity = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
    final var spans = InMemorySpanExporter.create();
    final URI endpoint;
    try (var telemetry = UnifiedRuntimeTelemetry.open(0, spans);
        var subscriptions = new UnifiedSnapshotSubscriptions(2, 2, () -> List.of(snapshot));
        var server = UnifiedMarketDataGrpcServer.start(0, serverIdentity.certificate(),
            serverIdentity.privateKey(), clientIdentity.certificate(), subscriptions, telemetry);
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()) {
      endpoint = URI.create("http://127.0.0.1:" + telemetry.metricsPort() + "/metrics");
      final var headers = new Metadata();
      final String traceId = "12345678901234567890123456789012";
      final String parent = "1234567890123456";
      headers.put(Metadata.Key.of("traceparent", Metadata.ASCII_STRING_MARSHALLER),
          "00-" + traceId + "-" + parent + "-01");
      final var channel = NettyChannelBuilder.forAddress("localhost", server.port())
          .sslContext(GrpcSslContexts.forClient()
              .trustManager(serverIdentity.certificate().toFile())
              .keyManager(clientIdentity.certificate().toFile(),
                  clientIdentity.privateKey().toFile()).build())
          .intercept(MetadataUtils.newAttachHeadersInterceptor(headers)).build();
      try {
        final var snapshots = MarketDataServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(5, TimeUnit.SECONDS).subscribeMarketDataSnapshots(
                SubscribeMarketDataRequest.newBuilder().addSymbols("XTAI:2330").build());
        assertThat(snapshots.next()).isEqualTo(snapshot);
      } finally {
        channel.shutdownNow();
        assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      }
      Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
          assertThat(spans.getFinishedSpanItems()).anySatisfy(span -> {
            assertThat(span.getKind()).isEqualTo(SpanKind.SERVER);
            assertThat(span.getTraceId()).isEqualTo(traceId);
            assertThat(span.getParentSpanId()).isEqualTo(parent);
          }));
      final var scrape = http.send(HttpRequest.newBuilder(endpoint)
          .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.ofString());
      assertThat(scrape.statusCode()).isEqualTo(200);
      assertThat(scrape.body()).contains("grpc_server_", "process_uptime_seconds");
    }
    try (var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()) {
      assertThatThrownBy(() -> http.send(HttpRequest.newBuilder(endpoint)
          .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.discarding()))
          .isInstanceOf(IOException.class);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  @Timeout(90)
  void acceptsOnlyTrustedClientCertificateAndServesCommittedSnapshot(
      boolean unavailableDiagnostics, @TempDir Path directory)
      throws Exception {
    final var snapshot = MarketDataSnapshot.newBuilder().setSchemaVersion(1)
        .setIsSnapshot(true).setTradingSessionId("2026-12-01-regular")
        .setVenueMic("XTAI").setSymbol("2330").setInstrumentSequence(3).build();
    final var serverIdentity = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
    final var clientIdentity = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
    final var untrustedIdentity = DisposableGrpcIdentity.create(
        directory, "untrusted", "clientAuth");
    try (var occupied = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        var telemetry = UnifiedRuntimeTelemetry.open(unavailableDiagnostics
            ? Map.of("SIMPLEMATCH_UMD_METRICS_PORT", Integer.toString(occupied.getLocalPort()),
                "SIMPLEMATCH_UMD_OTLP_ENDPOINT",
                "http://127.0.0.1:" + occupied.getLocalPort() + "/v1/traces")
            : Map.of());
        var subscriptions = new UnifiedSnapshotSubscriptions(2, 2, () -> List.of(snapshot));
        var server = UnifiedMarketDataGrpcServer.start(0,
            serverIdentity.certificate(), serverIdentity.privateKey(),
            clientIdentity.certificate(), subscriptions, telemetry)) {
      assertThat(telemetry.metricsPort()).isEqualTo(-1);
      final var authorized = NettyChannelBuilder.forAddress("localhost", server.port())
          .sslContext(GrpcSslContexts.forClient()
              .trustManager(serverIdentity.certificate().toFile())
              .keyManager(clientIdentity.certificate().toFile(),
                  clientIdentity.privateKey().toFile()).build())
          .build();
      final var anonymous = NettyChannelBuilder.forAddress("localhost", server.port())
          .sslContext(GrpcSslContexts.forClient()
              .trustManager(serverIdentity.certificate().toFile()).build())
          .build();
      final var untrusted = NettyChannelBuilder.forAddress("localhost", server.port())
          .sslContext(GrpcSslContexts.forClient()
              .trustManager(serverIdentity.certificate().toFile())
              .keyManager(untrustedIdentity.certificate().toFile(),
                  untrustedIdentity.privateKey().toFile()).build())
          .build();
      final var plaintext = ManagedChannelBuilder.forAddress("localhost", server.port())
          .usePlaintext().build();
      final var clients = List.of(authorized, anonymous, untrusted, plaintext);
      try {
        if (unavailableDiagnostics) {
          requireFailedExport(authorized, occupied);
        }
        final var request = SubscribeMarketDataRequest.newBuilder()
            .addSymbols("XTAI:2330").build();
        final var expected = MarketDataServiceGrpc.newBlockingStub(authorized)
            .withDeadlineAfter(5, TimeUnit.SECONDS)
            .subscribeMarketDataSnapshots(request);
        assertThat(expected.hasNext()).isTrue();
        assertThat(expected.next()).isEqualTo(snapshot);
        assertThatThrownBy(() -> MarketDataServiceGrpc.newBlockingStub(anonymous)
            .withDeadlineAfter(5, TimeUnit.SECONDS)
            .subscribeMarketDataSnapshots(request).hasNext())
            .isInstanceOf(StatusRuntimeException.class)
            .satisfies(failure -> assertThat(((StatusRuntimeException) failure)
                .getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE));
        for (var rejected : List.of(untrusted, plaintext)) {
          assertThatThrownBy(() -> MarketDataServiceGrpc.newBlockingStub(rejected)
              .withDeadlineAfter(5, TimeUnit.SECONDS)
              .subscribeMarketDataSnapshots(request).hasNext())
              .isInstanceOf(StatusRuntimeException.class)
              .satisfies(failure -> assertThat(((StatusRuntimeException) failure)
                  .getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE));
        }
        // Close while an authenticated client is still awaiting the next snapshot.
        server.close();
        try {
          assertThat(expected.hasNext()).isFalse();
        } catch (StatusRuntimeException terminated) {
          assertThat(terminated.getStatus().getCode())
              .isIn(Status.Code.CANCELLED, Status.Code.UNAVAILABLE);
        }
        assertThatThrownBy(() -> MarketDataServiceGrpc.newBlockingStub(authorized)
            .withDeadlineAfter(5, TimeUnit.SECONDS)
            .subscribeMarketDataSnapshots(request).hasNext())
            .isInstanceOf(StatusRuntimeException.class)
            .satisfies(failure -> assertThat(((StatusRuntimeException) failure)
                .getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE));
      } finally {
        clients.forEach(channel -> channel.shutdownNow());
        for (var client : clients) {
          assertThat(client.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
      }
    }
  }

  private static void requireFailedExport(ManagedChannel authorized, ServerSocket occupied)
      throws IOException {
    // End an authenticated RPC so the batch processor has a real span to export.
    assertThatThrownBy(() -> MarketDataServiceGrpc.newBlockingStub(authorized)
        .withDeadlineAfter(5, TimeUnit.SECONDS).subscribeMarketDataSnapshots(
            SubscribeMarketDataRequest.newBuilder().addSymbols(" ").build()).hasNext())
        .isInstanceOf(StatusRuntimeException.class)
        .satisfies(failure -> assertThat(((StatusRuntimeException) failure)
            .getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    occupied.setSoTimeout(5_000);
    try (var attempt = occupied.accept()) {
      attempt.setSoTimeout(1_000);
      final byte[] prefix = "POST /v1/traces ".getBytes(StandardCharsets.US_ASCII);
      assertThat(attempt.getInputStream().readNBytes(prefix.length)).containsExactly(prefix);
      // Closing without an HTTP response leaves the actual exporter unavailable.
    }
  }

}
