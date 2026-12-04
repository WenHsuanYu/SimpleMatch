package com.simplematch.marketdataprojection.unified.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.config.GrpcProperties;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataServiceGrpc;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.PriceLevel;
import com.simplematch.contracts.marketdata.runtime.v1.SubscribeMarketDataRequest;
import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotPublisher;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class UnifiedMarketDataGrpcConfigurationTest {
  @Test
  void exposesCommittedBootstrapAndNewVisibleSnapshotsThroughPublicGrpc() {
    final var store = mock(JdbcUnifiedMarketDataProjectionStore.class);
    final MarketDataSnapshot committed = snapshot(7);
    final MarketDataSnapshot next = snapshot(8);
    when(store.latestSnapshots()).thenReturn(List.of(committed));
    final var lifecycle = new AtomicReference<UnifiedMarketDataGrpcServer>();

    context(store)
        .withPropertyValues(
            "simplematch.market-data-projection.unified.enabled=true",
            "simplematch.market-data-projection.unified.grpc.port=0",
            "simplematch.market-data-projection.unified.grpc.subscriber-queue-capacity=2",
            "simplematch.market-data-projection.unified.grpc.maximum-subscribers=2")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var server = context.getBean(UnifiedMarketDataGrpcServer.class);
          lifecycle.set(server);
          assertThat(server.isRunning()).isTrue();
          assertThat(server.boundPort()).isPositive();
          final ManagedChannel channel =
              ManagedChannelBuilder.forAddress("127.0.0.1", server.boundPort())
                  .usePlaintext().build();
          try {
            final var observer = new RecordingObserver();
            MarketDataServiceGrpc.newStub(channel)
                .subscribeMarketDataSnapshots(
                    SubscribeMarketDataRequest.newBuilder().addSymbols("XTAI:2330").build(),
                    observer);
            assertThat(observer.next()).isEqualTo(committed);

            context.getBean(MarketDataSnapshotPublisher.class).publish(next);
            assertThat(observer.next()).isEqualTo(next);
            assertThat(observer.failure.get()).isNull();
          } finally {
            channel.shutdownNow();
          }
        });

    assertThat(lifecycle.get()).isNotNull();
    assertThat(lifecycle.get().isRunning()).isFalse();
  }

  @Test
  void doesNotCreateGrpcOrPublisherInLegacyProjectionMode() {
    context(mock(JdbcUnifiedMarketDataProjectionStore.class))
        .run(context -> {
          assertThat(context).hasNotFailed();
          assertThat(context).doesNotHaveBean(UnifiedMarketDataGrpcServer.class);
          assertThat(context).doesNotHaveBean(MarketDataSnapshotPublisher.class);
        });
  }

  @Test
  void realOldGrpcSubscriptionTerminatesBeforeNextGenerationBootstraps() {
    final var store = mock(JdbcUnifiedMarketDataProjectionStore.class);
    when(store.latestSnapshots()).thenReturn(List.of(snapshot(7)));
    context(store)
        .withPropertyValues(
            "simplematch.market-data-projection.unified.enabled=true",
            "simplematch.market-data-projection.unified.grpc.port=0")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var server = context.getBean(UnifiedMarketDataGrpcServer.class);
          final var request = SubscribeMarketDataRequest.newBuilder()
              .addSymbols("XTAI:2330").build();
          final ManagedChannel previous = ManagedChannelBuilder
              .forAddress("127.0.0.1", server.boundPort()).usePlaintext().build();
          try {
            final var oldStream = new RecordingObserver();
            MarketDataServiceGrpc.newStub(previous)
                .subscribeMarketDataSnapshots(request, oldStream);
            assertThat(oldStream.next()).isEqualTo(snapshot(7));

            server.stop();
            assertThat(server.isRunning()).isFalse();
            assertThat(oldStream.awaitTermination()).isTrue();
            when(store.latestSnapshots()).thenReturn(List.of(snapshot(1)));
            server.start();
            assertThat(server.boundPort()).isPositive();
            final ManagedChannel current = ManagedChannelBuilder
                .forAddress("127.0.0.1", server.boundPort()).usePlaintext().build();
            try {
              final var nextStream = new RecordingObserver();
              MarketDataServiceGrpc.newStub(current)
                  .subscribeMarketDataSnapshots(request, nextStream);
              assertThat(nextStream.next()).isEqualTo(snapshot(1));
              context.getBean(MarketDataSnapshotPublisher.class).publish(snapshot(2));
              assertThat(nextStream.next()).isEqualTo(snapshot(2));
              assertThat(oldStream.next()).isNull();
            } finally {
              current.shutdownNow();
            }
          } finally {
            previous.shutdownNow();
          }
        });
  }

  @Test
  void rejectsAdversarialSubscriptionQueuePreallocationBeforeAnyClientArrives() {
    assertThatThrownBy(() -> new UnifiedMarketDataGrpcProperties(50053, Integer.MAX_VALUE,
        512))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("multiplied by queue capacity exceeds 262144 total entries");
    assertThatThrownBy(() -> new UnifiedMarketDataGrpcProperties(50053, 1024, 1024))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new UnifiedMarketDataGrpcProperties(50053, 1, 262_144))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("allows at most 512 concurrent subscribers");
    assertThat(new UnifiedMarketDataGrpcProperties(null, null, null)
        .subscriberQueueCapacity()).isEqualTo(256);
  }

  private static ApplicationContextRunner context(JdbcUnifiedMarketDataProjectionStore store) {
    return new ApplicationContextRunner()
        .withUserConfiguration(UnifiedMarketDataGrpcConfiguration.class)
        .withBean(JdbcUnifiedMarketDataProjectionStore.class, () -> store)
        .withBean(GrpcProperties.class, () -> new GrpcProperties(null));
  }

  private static MarketDataSnapshot snapshot(long sequence) {
    final MarketDataSnapshot.Builder builder = MarketDataSnapshot.newBuilder()
        .setSchemaVersion(1)
        .setVenueMic("XTAI")
        .setSymbol("2330")
        .setInstrumentSequence(sequence)
        .setIsSnapshot(true);
    for (int level = 0; level < 5; level++) {
      builder.addBids(PriceLevel.newBuilder()
          .setPriceUnits(100 - level).setQuantityShares(level + 1));
      builder.addAsks(PriceLevel.newBuilder()
          .setPriceUnits(101 + level).setQuantityShares(level + 1));
    }
    return builder.build();
  }

  private static final class RecordingObserver implements StreamObserver<MarketDataSnapshot> {
    private final ArrayBlockingQueue<MarketDataSnapshot> values = new ArrayBlockingQueue<>(2);
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final CountDownLatch terminated = new CountDownLatch(1);

    @Override
    public void onNext(MarketDataSnapshot snapshot) {
      values.add(snapshot);
    }

    @Override
    public void onError(Throwable throwable) {
      failure.set(throwable);
      terminated.countDown();
    }

    @Override
    public void onCompleted() {
      terminated.countDown();
    }

    boolean awaitTermination() {
      try {
        return terminated.await(3, TimeUnit.SECONDS);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(
            "interrupted awaiting old gRPC stream termination", interrupted);
      }
    }

    MarketDataSnapshot next() {
      try {
        return values.poll(3, TimeUnit.SECONDS);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(
            "interrupted awaiting public market-data stream", interrupted);
      }
    }
  }
}
