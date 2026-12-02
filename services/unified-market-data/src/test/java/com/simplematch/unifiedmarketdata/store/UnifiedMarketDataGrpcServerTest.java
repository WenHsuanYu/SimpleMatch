package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Real authenticated TLS wire contract for the Local Unified Market Data server. */
class UnifiedMarketDataGrpcServerTest {
  @Test
  @Timeout(90)
  void acceptsOnlyTrustedClientCertificateAndServesCommittedSnapshot(@TempDir Path directory)
      throws Exception {
    final var snapshot = MarketDataSnapshot.newBuilder().setSchemaVersion(1)
        .setIsSnapshot(true).setTradingSessionId("2026-12-01-regular")
        .setVenueMic("XTAI").setSymbol("2330").setInstrumentSequence(3).build();
    final var serverIdentity = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
    final var clientIdentity = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
    final var untrustedIdentity = DisposableGrpcIdentity.create(
        directory, "untrusted", "clientAuth");
    try (var subscriptions = new UnifiedSnapshotSubscriptions(2, 2, () -> List.of(snapshot));
        var server = UnifiedMarketDataGrpcServer.start(0,
            serverIdentity.certificate(), serverIdentity.privateKey(),
            clientIdentity.certificate(), subscriptions)) {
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

}
