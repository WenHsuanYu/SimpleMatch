package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Verifies deployed snapshot observation through the public market-data gRPC interface. */
class MarketDataSnapshotObserverTest {
  @Test
  void observesThroughMutuallyAuthenticatedTls(@TempDir Path temporary) throws Exception {
    final var serverIdentity = identity(temporary, "server", "serverAuth");
    final var clientIdentity = identity(temporary, "client", "clientAuth");
    final var ssl = GrpcSslContexts.forServer(serverIdentity.certificate().toFile(),
        serverIdentity.privateKey().toFile())
        .trustManager(clientIdentity.certificate().toFile())
        .clientAuth(ClientAuth.REQUIRE).build();
    final Server server = NettyServerBuilder.forPort(0).sslContext(ssl)
        .addService(new MarketDataServiceGrpc.MarketDataServiceImplBase() {
          @Override
          public void subscribeMarketDataSnapshots(SubscribeMarketDataRequest request,
              StreamObserver<MarketDataSnapshot> observer) {
            observer.onNext(MarketDataSnapshot.newBuilder().setIsSnapshot(true)
                .setVenueMic("XTAI").setSymbol("2330").setEventId("secure-snapshot").build());
            observer.onCompleted();
          }
        }).build().start();
    try {
      final var observed = MarketDataSnapshotObserver.observeTls("127.0.0.1", server.getPort(),
          "XTAI", "2330", Duration.ofSeconds(5), serverIdentity.certificate(),
          clientIdentity.certificate(), clientIdentity.privateKey());
      assertThat(observed.eventId()).isEqualTo("secure-snapshot");
      assertThatThrownBy(() -> MarketDataSnapshotObserver.observeTls(
          "127.0.0.1", server.getPort(), "XTAI", "2330", Duration.ofSeconds(5),
          clientIdentity.certificate(), clientIdentity.certificate(), clientIdentity.privateKey()))
          .isInstanceOf(io.grpc.StatusRuntimeException.class);
    } finally {
      server.shutdownNow();
    }
  }

  private record Identity(Path certificate, Path privateKey) {}

  private static Identity identity(Path directory, String name, String usage) throws Exception {
    final var certificate = directory.resolve(name + ".crt");
    final var key = directory.resolve(name + ".key");
    final var command = List.of("openssl", "req", "-x509", "-newkey", "rsa:2048",
        "-noenc", "-days", "1", "-keyout", key.toString(), "-out", certificate.toString(),
        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
        "-addext", "extendedKeyUsage=" + usage);
    final var process = new ProcessBuilder(command)
        .redirectError(ProcessBuilder.Redirect.DISCARD)
        .redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
    try {
      if (!process.waitFor(15, TimeUnit.SECONDS) || process.exitValue() != 0) {
        throw new IllegalStateException("Unable to create disposable TLS identity");
      }
      return new Identity(certificate, key);
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }

  @Test
  void observesOneCompleteSnapshotForTheRequestedInstrument() throws Exception {
    final MarketDataSnapshot snapshot =
        MarketDataSnapshot.newBuilder()
            .setSchemaVersion(1)
            .setEventId("snapshot-3")
            .setSourceMatchingEventId("matching-event-3")
            .setTradingSessionId("2026-08-27-regular")
            .setVenueMic("XTAI")
            .setSymbol("2330")
            .setInstrumentSequence(3L)
            .setSourcePartitionId(4)
            .setSourceKafkaOffset(91L)
            .setGeneratedAtUnixMs(1_788_000_000_000L)
            .setIsSnapshot(true)
            .build();
    final Server server =
        ServerBuilder.forPort(0)
            .addService(
                new MarketDataServiceGrpc.MarketDataServiceImplBase() {
                  @Override
                  public void subscribeMarketDataSnapshots(
                      SubscribeMarketDataRequest request,
                      StreamObserver<MarketDataSnapshot> observer) {
                    assertThat(request.getSymbolsList()).containsExactly("XTAI:2330");
                    observer.onNext(snapshot);
                    observer.onCompleted();
                  }
                })
            .build()
            .start();

    try {
      final AtomicBoolean ready = new AtomicBoolean();
      final MarketDataSnapshotObserver.Observation observation =
          MarketDataSnapshotObserver.observe(
              "127.0.0.1",
              server.getPort(),
              "XTAI",
              "2330",
              Duration.ofSeconds(5),
              () -> ready.set(true));

      assertThat(ready).isTrue();
      assertThat(observation.eventId()).isEqualTo("snapshot-3");
      assertThat(observation.sourceMatchingEventId()).isEqualTo("matching-event-3");
      assertThat(observation.instrumentSequence()).isEqualTo(3L);
      assertThat(observation.sourcePartitionId()).isEqualTo(4);
      assertThat(observation.sourceKafkaOffset()).isEqualTo(91L);
      assertThat(observation.completeSnapshot()).isTrue();
    } finally {
      server.shutdownNow();
    }
  }
}
