package com.simplematch.tools.riskmatchinge2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import io.grpc.Server;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.netty.handler.ssl.ClientAuth;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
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
    final var expectedInstrument =
        VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330").build();
    final Server server = NettyServerBuilder.forPort(0).sslContext(ssl)
        .addService(new MarketDataServiceGrpc.MarketDataServiceImplBase() {
          @Override
          public void subscribeMarketDataSnapshots(SubscribeMarketDataRequest request,
              StreamObserver<MarketDataSnapshot> observer) {
            assertThat(request.getInstrumentsList()).containsExactly(expectedInstrument);
            observer.onNext(MarketDataSnapshot.newBuilder().setIsSnapshot(true)
                .setInstrument(expectedInstrument).setEventId("secure-snapshot")
                .setSourceMatchingEventId("matching-event-3")
                .setTradingSessionId("2026-08-27-regular")
                .setInstrumentSequence(3L).setSourcePartitionId(4)
                .setSourceKafkaOffset(91L).build());
            observer.onCompleted();
          }
        }).build().start();
    try {
      final var endpoint = new MarketDataSnapshotObserver.Endpoint("127.0.0.1", server.getPort());
      final var instrument = new MarketDataSnapshotObserver.Instrument("XTAI", "2330");
      final var observed = MarketDataSnapshotObserver.observeTls(
          endpoint, instrument, Duration.ofSeconds(5),
          new MarketDataSnapshotObserver.ClientTlsIdentity(
              serverIdentity.certificate(), clientIdentity.certificate(),
              clientIdentity.privateKey()));
      assertThat(observed.getEventId()).isEqualTo("secure-snapshot");
      assertThat(observed.getSourceMatchingEventId()).isEqualTo("matching-event-3");
      assertThat(observed.getTradingSessionId()).isEqualTo("2026-08-27-regular");
      assertThat(observed.getInstrumentSequence()).isEqualTo(3L);
      assertThat(observed.getSourcePartitionId()).isEqualTo(4);
      assertThat(observed.getSourceKafkaOffset()).isEqualTo(91L);
      assertThat(observed.getIsSnapshot()).isTrue();
      assertThatThrownBy(() -> MarketDataSnapshotObserver.observeTls(
          endpoint, instrument, Duration.ofSeconds(5),
          new MarketDataSnapshotObserver.ClientTlsIdentity(clientIdentity.certificate(),
              clientIdentity.certificate(), clientIdentity.privateKey())))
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
}
