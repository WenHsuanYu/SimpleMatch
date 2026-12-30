package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.proto.v1.VenueInstrument;
import com.simplematch.proto.v1.marketdata.MarketDataServiceGrpc;
import com.simplematch.proto.v1.marketdata.MarketDataSnapshot;
import com.simplematch.proto.v1.marketdata.SubscribeMarketDataRequest;
import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.StatusRuntimeException;
import java.net.InetAddress;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Actual gRPC wire regression for the unchanged marketdata_service.proto subscription. */
class GrpcMarketDataServiceTest {
  @Test
  void existingSubscribeRpcBootstrapsCompleteSnapshotFilteredByRequestedSymbol()
      throws Exception {
    final var header = new BookSnapshot.SnapshotHeader(
        "", "", "", 7, new BookSnapshot.SourcePosition(0, 0L, 0L));
    final var initialDomain = new BookSnapshot(
        header,
        new BookSnapshot.Instrument("XTAI", "2330"),
        BookSnapshot.BookDepth.EMPTY,
        BookSnapshot.TradeActivity.EMPTY);
    final var otherDomain = new BookSnapshot(
        header,
        new BookSnapshot.Instrument("XTAI", "2317"),
        BookSnapshot.BookDepth.EMPTY,
        BookSnapshot.TradeActivity.EMPTY);
    final MarketDataSnapshot initial = ProtobufBookSnapshotCodec.toProto(initialDomain);
    try (var subscriptions = new SnapshotSubscriptionHub(4, 4,
            () -> List.of(initialDomain, otherDomain))) {
      final var service = new GrpcMarketDataService(subscriptions);
      final var server = ServerBuilder.forPort(0).addService(service).build().start();
      final var channel = ManagedChannelBuilder.forAddress(
          InetAddress.getLoopbackAddress().getHostAddress(), server.getPort())
          .usePlaintext().build();
      try {
        final var request = SubscribeMarketDataRequest.newBuilder()
            .addInstruments(
                VenueInstrument.newBuilder().setVenueMic("XTAI").setSymbol("2330")).build();
        final var reader = MarketDataServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(5, TimeUnit.SECONDS)
            .subscribeMarketDataSnapshots(request);
        assertThat(reader.hasNext()).isTrue();
        assertThat(reader.next()).isEqualTo(initial);
        subscriptions.failAll(new IllegalStateException("Source requires revalidation"));
        assertThatThrownBy(reader::hasNext).isInstanceOf(StatusRuntimeException.class);
      } finally {
        channel.shutdownNow();
        server.shutdownNow();
        assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      }
    }
  }
}
