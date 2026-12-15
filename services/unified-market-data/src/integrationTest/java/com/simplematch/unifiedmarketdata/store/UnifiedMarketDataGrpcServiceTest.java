package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import io.grpc.ManagedChannelBuilder;
import io.grpc.ServerBuilder;
import io.grpc.StatusRuntimeException;
import java.net.InetAddress;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Actual gRPC wire regression for the unchanged marketdata_service.proto subscription. */
class UnifiedMarketDataGrpcServiceTest {
  @Test
  void existingSubscribeRpcBootstrapsCompleteSnapshotFilteredByRequestedSymbol()
      throws Exception {
    final var initial = MarketDataSnapshot.newBuilder().setSchemaVersion(1)
        .setIsSnapshot(true).setVenueMic("XTAI").setSymbol("2330")
        .setInstrumentSequence(7).build();
    final var other = initial.toBuilder().setSymbol("2317").build();
    try (var subscriptions = new UnifiedSnapshotSubscriptions(4, 4,
            () -> List.of(initial, other))) {
      final var service = new UnifiedMarketDataGrpcService(subscriptions);
      final var server = ServerBuilder.forPort(0).addService(service).build().start();
      final var channel = ManagedChannelBuilder.forAddress(
          InetAddress.getLoopbackAddress().getHostAddress(), server.getPort())
          .usePlaintext().build();
      try {
        final var request = SubscribeMarketDataRequest.newBuilder().addSymbols("XTAI:2330").build();
        final var reader = MarketDataServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(5, TimeUnit.SECONDS)
            .subscribeMarketDataSnapshots(request);
        assertThat(reader.hasNext()).isTrue();
        assertThat(reader.next()).isEqualTo(initial);
        subscriptions.fail(new IllegalStateException("Source requires revalidation"));
        assertThatThrownBy(reader::hasNext).isInstanceOf(StatusRuntimeException.class);
      } finally {
        channel.shutdownNow();
        server.shutdownNow();
        assertThat(server.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      }
    }
  }
}
