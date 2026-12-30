package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Real authenticated TLS wire contract for the Local Market Data server. */
class GrpcMarketDataServerTest {
  @Test
  @Timeout(90)
  @SuppressWarnings("try")
  void acceptsOnlyTrustedClientCertificateAndServesCommittedSnapshot(@TempDir Path directory)
      throws Exception {
    final var domainSnapshot = new BookSnapshot(
        new BookSnapshot.SnapshotHeader(
            "", "", "2026-12-01-regular", 3, new BookSnapshot.SourcePosition(0, 0L, 0L)),
        new BookSnapshot.Instrument("XTAI", "2330"),
        BookSnapshot.BookDepth.EMPTY,
        BookSnapshot.TradeActivity.EMPTY);
    final MarketDataSnapshot snapshot = ProtobufBookSnapshotCodec.toProto(domainSnapshot);
    final var serverIdentity = DisposableGrpcIdentity.create(directory, "server", "serverAuth");
    final var clientIdentity = DisposableGrpcIdentity.create(directory, "client", "clientAuth");
    final var untrustedIdentity = DisposableGrpcIdentity.create(
        directory, "untrusted", "clientAuth");
    try (var subscriptions = new SnapshotSubscriptionHub(2, 2, () -> List.of(domainSnapshot));
        var server = GrpcMarketDataServer.builder(
            new GrpcMarketDataServer.TlsIdentity(
                serverIdentity.certificate(),
                serverIdentity.privateKey(),
                clientIdentity.certificate()),
            subscriptions).start()) {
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
                .addInstruments(
                    VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330")).build();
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
