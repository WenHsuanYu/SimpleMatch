package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Real subscriber handoff and slow-stream isolation through the public observer interface. */
class UnifiedSnapshotSubscriptionsTest {
  @Test
  void registeringBeforeBootstrapDoesNotLoseConcurrentLatestAndFiltersByInstrument()
      throws Exception {
    final var loading = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var received = new ArrayBlockingQueue<MarketDataSnapshot>(4);
    try (var subscriptions = new UnifiedSnapshotSubscriptions(2, 2, () -> {
      loading.countDown();
      try {
        if (!release.await(4, TimeUnit.SECONDS)) {
          throw new IllegalStateException("PG snapshot load did not resume");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("PG snapshot bootstrap interrupted", interrupted);
      }
      return List.of(snapshot("XTAI", "2330", 3), snapshot("XTAI", "2317", 9));
    })) {
      final var registration = subscriptions.subscribe(Set.of("XTAI:2330"),
          observer(received));
      try {
        assertThat(loading.await(2, TimeUnit.SECONDS)).isTrue();
        subscriptions.publish(snapshot("XTAI", "2330", 2));
        subscriptions.publish(snapshot("XTAI", "2330", 4));
        release.countDown();
        assertThat(received.poll(3, TimeUnit.SECONDS)).isEqualTo(snapshot("XTAI", "2330", 3));
        assertThat(received.poll(3, TimeUnit.SECONDS)).isEqualTo(snapshot("XTAI", "2330", 4));
        assertThat(received.poll(250, TimeUnit.MILLISECONDS)).isNull();
      } finally {
        release.countDown();
        registration.close();
      }
    }
  }

  @Test
  void saturatedSlowSubscriberCannotBlockAnotherSubscriberOrPublications() throws Exception {
    final var entered = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var failed = new CountDownLatch(1);
    final var failure = new AtomicReference<Throwable>();
    final var fast = new ArrayBlockingQueue<MarketDataSnapshot>(4);
    try (var subscriptions = new UnifiedSnapshotSubscriptions(1, 2, List::of);
        var _ = subscriptions.subscribe(Set.of(), new StreamObserver<MarketDataSnapshot>() {
          @Override
          public void onNext(MarketDataSnapshot value) {
            entered.countDown();
            try {
              release.await(4, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
            }
          }

          @Override
          public void onError(Throwable cause) {
            failure.set(cause);
            failed.countDown();
          }

          @Override
          public void onCompleted() {}
        });
        var _ = subscriptions.subscribe(Set.of(), observer(fast))) {
      subscriptions.publish(snapshot("XTAI", "2330", 1));
      assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      assertThat(fast.poll(3, TimeUnit.SECONDS)).isEqualTo(snapshot("XTAI", "2330", 1));
      subscriptions.publish(snapshot("XTAI", "2330", 2));
      assertThat(fast.poll(3, TimeUnit.SECONDS)).isEqualTo(snapshot("XTAI", "2330", 2));
      subscriptions.publish(snapshot("XTAI", "2330", 3));
      release.countDown();
      assertThat(fast.poll(3, TimeUnit.SECONDS)).isEqualTo(snapshot("XTAI", "2330", 3));
      assertThat(failed.await(3, TimeUnit.SECONDS)).isTrue();
      assertThat(failure.get()).isNotNull();
    } finally {
      release.countDown();
    }
  }

  @Test
  void staleSourceFailureTerminatesSubscribersWithErrorForReconnection()
      throws Exception {
    final var failed = new CountDownLatch(1);
    final var observedFailure = new AtomicReference<Throwable>();
    final var subscriptions = new UnifiedSnapshotSubscriptions(2, 1, List::of);
    subscriptions.subscribe(Set.of(), new StreamObserver<MarketDataSnapshot>() {
      @Override
      public void onNext(MarketDataSnapshot value) {}

      @Override
      public void onError(Throwable cause) {
        observedFailure.set(cause);
        failed.countDown();
      }

      @Override
      public void onCompleted() {}
    });
    subscriptions.fail(new IllegalStateException("Source generation requires revalidation"));
    assertThat(failed.await(3, TimeUnit.SECONDS)).isTrue();
    assertThat(observedFailure.get()).hasMessageContaining("Source generation");
    assertThatThrownBy(() -> subscriptions.subscribe(Set.of(), observer(
        new ArrayBlockingQueue<>(2)))).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void cancelledStreamRemainsOwnedUntilItsTerminalCallbackReturns() throws Exception {
    final var terminalEntered = new CountDownLatch(1);
    final var terminalRelease = new CountDownLatch(1);
    final var subscriptions = new UnifiedSnapshotSubscriptions(2, 1, List::of);
    final var stream = subscriptions.subscribe(Set.of(), new StreamObserver<>() {
      @Override
      public void onNext(MarketDataSnapshot value) {}

      @Override
      public void onError(Throwable cause) {}

      @Override
      public void onCompleted() {
        terminalEntered.countDown();
        try {
          terminalRelease.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    });
    try {
      stream.close();
      assertThat(terminalEntered.await(2, TimeUnit.SECONDS)).isTrue();
      // Cancellation alone must not release a subscriber slot or prove quiescence.
      assertThatThrownBy(() -> subscriptions.subscribe(Set.of(),
          observer(new ArrayBlockingQueue<>(2)))).isInstanceOf(IllegalStateException.class);
      subscriptions.close();
      assertThatThrownBy(() -> subscriptions.awaitTermination(Duration.ofMillis(100)))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining("terminate");
    } finally {
      terminalRelease.countDown();
      subscriptions.close();
      subscriptions.awaitTermination(Duration.ofSeconds(3));
    }
    assertThatThrownBy(() -> subscriptions.subscribe(Set.of(),
        observer(new ArrayBlockingQueue<>(2)))).isInstanceOf(IllegalStateException.class);
  }

  private static StreamObserver<MarketDataSnapshot> observer(
      ArrayBlockingQueue<MarketDataSnapshot> output) {
    return new StreamObserver<>() {
      @Override
      public void onNext(MarketDataSnapshot value) {
        output.add(value);
      }

      @Override
      public void onError(Throwable cause) {}

      @Override
      public void onCompleted() {}
    };
  }

  private static MarketDataSnapshot snapshot(String venue, String symbol, long version) {
    return MarketDataSnapshot.newBuilder()
        .setSchemaVersion(1)
        .setIsSnapshot(true)
        .setVenueMic(venue)
        .setSymbol(symbol)
        .setInstrumentSequence(version)
        .build();
  }
}
