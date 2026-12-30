package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketdata.store.SnapshotSubscriptionHub.SnapshotSink;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Real subscriber handoff, context propagation, and slow-stream isolation tests. */
class SnapshotSubscriptionHubTest {
  @Test
  void registeringBeforeBootstrapDoesNotLoseConcurrentLatestAndFiltersByInstrument()
      throws Exception {
    final var loading = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var received = new ArrayBlockingQueue<BookSnapshot>(4);
    final var registry = ObservationRegistry.create();
    final var observedInSubscriber = new AtomicReference<Observation>();
    final var parent = Observation.start("market-data.subscribe.test", registry);
    try (var subscriptions = new SnapshotSubscriptionHub(2, 2, () -> {
      observedInSubscriber.set(registry.getCurrentObservation());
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
      final SnapshotSubscriptionHub.Subscription registration;
      try (Observation.Scope _ = parent.openScope()) {
        registration = subscriptions.subscribe(Set.of("XTAI:2330"), sink(received));
      }
      try {
        assertThat(loading.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(observedInSubscriber.get()).isSameAs(parent);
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
    } finally {
      parent.stop();
    }
  }

  @Test
  void saturatedSlowSubscriberCannotBlockAnotherSubscriberOrPublications() throws Exception {
    final var entered = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var failed = new CountDownLatch(1);
    final var failure = new AtomicReference<Throwable>();
    final var fast = new ArrayBlockingQueue<BookSnapshot>(4);
    try (var subscriptions = new SnapshotSubscriptionHub(1, 2, List::of);
        var _ = subscriptions.subscribe(Set.of(), new SnapshotSink() {
          @Override
          public void onNext(BookSnapshot value) {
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
        var _ = subscriptions.subscribe(Set.of(), sink(fast))) {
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
    final var subscriptions = new SnapshotSubscriptionHub(2, 1, List::of);
    subscriptions.subscribe(Set.of(), new SnapshotSink() {
      @Override
      public void onNext(BookSnapshot value) {}

      @Override
      public void onError(Throwable cause) {
        observedFailure.set(cause);
        failed.countDown();
      }

      @Override
      public void onCompleted() {}
    });
    subscriptions.failAll(new IllegalStateException("Source generation requires revalidation"));
    assertThat(failed.await(3, TimeUnit.SECONDS)).isTrue();
    assertThat(observedFailure.get()).hasMessageContaining("Source generation");
    assertThatThrownBy(() -> subscriptions.subscribe(Set.of(), sink(
        new ArrayBlockingQueue<>(2)))).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void cancelledStreamRemainsOwnedUntilItsTerminalCallbackReturns() throws Exception {
    final var terminalEntered = new CountDownLatch(1);
    final var terminalRelease = new CountDownLatch(1);
    final var subscriptions = new SnapshotSubscriptionHub(2, 1, List::of);
    final var stream = subscriptions.subscribe(Set.of(), new SnapshotSink() {
      @Override
      public void onNext(BookSnapshot value) {}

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
      // Cancellation alone must not release a subscriber slot before its callback terminates.
      assertThatThrownBy(() -> subscriptions.subscribe(Set.of(),
          sink(new ArrayBlockingQueue<>(2)))).isInstanceOf(IllegalStateException.class);
      subscriptions.close();
      assertThatThrownBy(() -> subscriptions.awaitTermination(Duration.ofMillis(100)))
          .isInstanceOf(IllegalStateException.class).hasMessageContaining("terminate");
    } finally {
      terminalRelease.countDown();
      subscriptions.close();
      subscriptions.awaitTermination(Duration.ofSeconds(3));
    }
    assertThatThrownBy(() -> subscriptions.subscribe(Set.of(),
        sink(new ArrayBlockingQueue<>(2)))).isInstanceOf(IllegalStateException.class);
  }

  private static SnapshotSink sink(ArrayBlockingQueue<BookSnapshot> output) {
    return new SnapshotSink() {
      @Override
      public void onNext(BookSnapshot value) {
        output.add(value);
      }

      @Override
      public void onError(Throwable cause) {}

      @Override
      public void onCompleted() {}
    };
  }

  private static BookSnapshot snapshot(String venue, String symbol, long version) {
    return new BookSnapshot(
        new BookSnapshot.SnapshotHeader(
            "", "", "", version, new BookSnapshot.SourcePosition(0, 0L, 0L)),
        new BookSnapshot.Instrument(venue, symbol),
        BookSnapshot.BookDepth.EMPTY,
        BookSnapshot.TradeActivity.EMPTY);
  }
}
