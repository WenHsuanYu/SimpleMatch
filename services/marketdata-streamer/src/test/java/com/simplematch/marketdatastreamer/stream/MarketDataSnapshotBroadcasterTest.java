package com.simplematch.marketdatastreamer.stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class MarketDataSnapshotBroadcasterTest {
  @Test
  void publishesOnlyMatchingSymbolsAndKeepsCompleteSnapshots() throws Exception {
    final MarketDataSnapshotBroadcaster broadcaster = new MarketDataSnapshotBroadcaster(4);
    final RecordingObserver observer = new RecordingObserver();
    try (MarketDataSnapshotSubscription ignored =
        broadcaster.subscribe(Set.of("XTAI:2330"), observer)) {
      broadcaster.publish(snapshot("XTAI", "2330", 7));
      broadcaster.publish(snapshot("XTAI", "2317", 8));

      assertThat(observer.await(1)).isTrue();
      assertThat(observer.values).extracting(MarketDataSnapshot::getSymbol).containsExactly("2330");
      assertThat(observer.values.getFirst().getInstrumentSequence()).isEqualTo(7);
      assertThat(observer.values.getFirst().getBidsCount()).isEqualTo(1);
      assertThat(observer.values.getFirst().getAsksCount()).isEqualTo(1);
    }
  }

  @Test
  void acceptsTheProtoSymbolOnlyFilterAcrossVenues() throws Exception {
    final MarketDataSnapshotBroadcaster broadcaster = new MarketDataSnapshotBroadcaster(4);
    final RecordingObserver observer = new RecordingObserver();
    try (MarketDataSnapshotSubscription ignored =
        broadcaster.subscribe(Set.of("2330"), observer)) {
      broadcaster.publish(snapshot("XTAI", "2330", 7));

      assertThat(observer.await(1)).isTrue();
      assertThat(observer.values).extracting(MarketDataSnapshot::getSymbol).containsExactly("2330");
    }
  }

  @Test
  void rejectsBlankSymbolsAtTheSubscriptionSeam() {
    final MarketDataSnapshotBroadcaster broadcaster = new MarketDataSnapshotBroadcaster(4);

    assertThatThrownBy(() -> broadcaster.subscribe(Set.of(" "), new RecordingObserver()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("symbol");
  }

  @Test
  void rejectsSubscriptionsAfterTheConfiguredBulkheadIsFull() {
    final MarketDataSnapshotBroadcaster broadcaster = new MarketDataSnapshotBroadcaster(4, 1);
    final RecordingObserver first = new RecordingObserver();
    final MarketDataSnapshotSubscription ignored = broadcaster.subscribe(Set.of(), first);

    try {
      assertThatThrownBy(() -> broadcaster.subscribe(Set.of(), new RecordingObserver()))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("subscriber limit");
    } finally {
      ignored.close();
      broadcaster.close();
    }
  }

  @Test
  void terminatesStalledSubscriberWhenItsBoundedQueueIsFull() throws Exception {
    final MarketDataSnapshotBroadcaster broadcaster = new MarketDataSnapshotBroadcaster(1);
    final BlockingObserver observer = new BlockingObserver();
    try (MarketDataSnapshotSubscription ignored =
        broadcaster.subscribe(Set.of(), observer)) {
      broadcaster.publish(snapshot("XTAI", "2330", 1));
      assertThat(observer.started.await(1, TimeUnit.SECONDS)).isTrue();

      broadcaster.publish(snapshot("XTAI", "2330", 2));
      broadcaster.publish(snapshot("XTAI", "2330", 3));

      assertThat(observer.error.await(1, TimeUnit.SECONDS)).isTrue();
      assertThat(observer.failure).hasMessageContaining("slow market-data subscriber");
    }
  }

  @Test
  void handsOffBootstrapToQueuedLiveUpdatesWithoutRegressing() throws Exception {
    final var loading = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var newest = snapshot("XTAI", "2330", 3);
    final var other = snapshot("ROCO", "2330", 8);
    final var third = snapshot("XTAI", "2317", 1);
    final var live = snapshot("XTAI", "2330", 4);
    final var observer = new RecordingObserver();
    try (var broadcaster =
            new MarketDataSnapshotBroadcaster(
                2,
                4,
                () -> {
                  loading.countDown();
                  awaitGate(release);
                  return List.of(newest, other, third);
                });
        var subscription = broadcaster.subscribe(Set.of(), observer)) {
      assertThat(loading.await(2, TimeUnit.SECONDS)).isTrue();
      broadcaster.publish(snapshot("XTAI", "2330", 2));
      broadcaster.publish(live);
      release.countDown();
      assertThat(observer.await(4)).isTrue();
      assertThat(observer.values).containsExactly(newest, other, third, live);
    } finally {
      release.countDown();
    }
  }

  @Test
  void slowSubscriberTerminalCallbackCannotDelayAnotherSubscriberOrPublisher() throws Exception {
    final var entered = new CountDownLatch(1);
    final var errorEntered = new CountDownLatch(1);
    final var releaseError = new CountDownLatch(1);
    final var slow = new RecordingObserver() {
      @Override
      public void onNext(MarketDataSnapshot value) {
        entered.countDown();
        try {
          Thread.sleep(Duration.ofSeconds(10));
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        }
      }

      @Override
      public void onError(Throwable failure) {
        errorEntered.countDown();
        // A client-controlled callback may block even while its delivery thread is interrupted.
        Thread.interrupted();
        awaitGate(releaseError);
      }
    };
    final var fast = new RecordingObserver();
    try (var broadcaster = new MarketDataSnapshotBroadcaster(1);
        var slowSubscription = broadcaster.subscribe(Set.of(), slow);
        var fastSubscription = broadcaster.subscribe(Set.of(), fast)) {
      broadcaster.publish(snapshot("XTAI", "2330", 1));
      assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      assertThat(fast.await(1)).isTrue();
      broadcaster.publish(snapshot("XTAI", "2330", 2));
      assertThat(fast.await(2)).isTrue();
      final var third = snapshot("XTAI", "2330", 3);
      final var publication = CompletableFuture.runAsync(() -> broadcaster.publish(third));
      try {
        assertThat(errorEntered.await(2, TimeUnit.SECONDS)).isTrue();
        publication.get(2, TimeUnit.SECONDS);
        assertThat(fast.await(3)).isTrue();
        assertThat(fast.values.getLast()).isEqualTo(third);
      } finally {
        releaseError.countDown();
      }
    }
  }

  @Test
  void waitsForGrpcTransportReadinessBeforeSendingBootstrapOrLiveSnapshots() throws Exception {
    final var ready = new AtomicBoolean();
    final var handler = new AtomicReference<Runnable>();
    final var values = new ArrayBlockingQueue<MarketDataSnapshot>(4);
    final ServerCallStreamObserver<MarketDataSnapshot> observer = mock();
    when(observer.isReady()).thenAnswer(ignored -> ready.get());
    doAnswer(call -> {
      handler.set(call.getArgument(0));
      return null;
    }).when(observer).setOnReadyHandler(any(Runnable.class));
    doAnswer(call -> {
      values.add(call.getArgument(0));
      return null;
    }).when(observer).onNext(any(MarketDataSnapshot.class));
    final var initial = snapshot("XTAI", "2330", 1);
    final var live = snapshot("XTAI", "2330", 2);
    try (var broadcaster = new MarketDataSnapshotBroadcaster(1, 2, () -> List.of(initial));
        var subscription = broadcaster.subscribe(Set.of(), observer)) {
      broadcaster.publish(live);
      assertThat(values.poll(300, TimeUnit.MILLISECONDS)).isNull();
      assertThat(handler.get()).isNotNull();
      ready.set(true);
      handler.get().run();
      assertThat(values.poll(2, TimeUnit.SECONDS)).isEqualTo(initial);
      assertThat(values.poll(2, TimeUnit.SECONDS)).isEqualTo(live);
    }
  }

  @Test
  void appliesQualifiedAndSymbolOnlyFiltersToDurableBootstrap() throws Exception {
    final var tw = snapshot("XTAI", "2330", 3);
    final var otc = snapshot("ROCO", "2330", 1);
    final var unrelated = snapshot("XTAI", "2317", 6);
    final var qualified = new RecordingObserver();
    final var symbolOnly = new RecordingObserver();
    final var live = snapshot("XTAI", "2330", 4);
    try (var broadcaster = new MarketDataSnapshotBroadcaster(1, 2,
            () -> List.of(tw, otc, unrelated));
        var qualifiedSubscription = broadcaster.subscribe(Set.of("XTAI:2330"), qualified);
        var symbolSubscription = broadcaster.subscribe(Set.of("2330"), symbolOnly)) {
      broadcaster.publish(live);
      assertThat(qualified.await(2)).isTrue();
      assertThat(symbolOnly.await(3)).isTrue();
      assertThat(qualified.values).containsExactly(tw, live);
      assertThat(symbolOnly.values).containsExactly(tw, otc, live);
    }
  }

  private static void awaitGate(CountDownLatch gate) {
    try {
      if (!gate.await(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("test gate timed out");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("test gate interrupted", interrupted);
    }
  }

  private static MarketDataSnapshot snapshot(String venue, String symbol, long sequence) {
    return MarketDataSnapshot.newBuilder()
        .setSchemaVersion(1)
        .setEventId("event-" + sequence)
        .setSourceMatchingEventId("matching-event-" + sequence)
        .setTradingSessionId("2026-08-12-regular")
        .setVenueMic(venue)
        .setSymbol(symbol)
        .setInstrumentSequence(sequence)
        .setSourcePartitionId(0)
        .setSourceKafkaOffset(sequence)
        .setGeneratedAtUnixMs(sequence)
        .setIsSnapshot(true)
        .addBids(
            com.simplematch.contracts.marketdata.runtime.v1.PriceLevel.newBuilder()
                .setPriceUnits(100)
                .setQuantityShares(10)
                .build())
        .addAsks(
            com.simplematch.contracts.marketdata.runtime.v1.PriceLevel.newBuilder()
                .setPriceUnits(101)
                .setQuantityShares(11)
                .build())
        .build();
  }

  private static class RecordingObserver implements StreamObserver<MarketDataSnapshot> {
    private final List<MarketDataSnapshot> values = new CopyOnWriteArrayList<>();

    @Override
    public void onNext(MarketDataSnapshot value) {
      values.add(value);
    }

    @Override
    public void onError(Throwable throwable) {
      // The broadcaster owns completion semantics; this observer only records values in this test.
    }

    @Override
    public void onCompleted() {}

    boolean await(int expected) throws InterruptedException {
      final long deadline = System.nanoTime() + Duration.ofSeconds(1).toNanos();
      while (values.size() < expected && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
      return values.size() >= expected;
    }
  }

  private static final class BlockingObserver implements StreamObserver<MarketDataSnapshot> {
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch error = new CountDownLatch(1);
    private Throwable failure;

    @Override
    public void onNext(MarketDataSnapshot value) {
      started.countDown();
      try {
        Thread.sleep(Duration.ofSeconds(5));
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    }

    @Override
    public void onError(Throwable throwable) {
      failure = throwable;
      error.countDown();
    }

    @Override
    public void onCompleted() {}
  }
}
