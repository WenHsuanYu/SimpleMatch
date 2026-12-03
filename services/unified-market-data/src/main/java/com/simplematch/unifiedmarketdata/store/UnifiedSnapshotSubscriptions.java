package com.simplematch.unifiedmarketdata.store;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Bounded complete-Snapshot streams with registration-before-durable-bootstrap handoff.
 *
 * <p>Publish never invokes client callbacks or reads PostgreSQL; each subscriber owns a virtual
 * delivery thread, a bounded queue and independent instrument-sequence watermarks.
 */
public final class UnifiedSnapshotSubscriptions implements AutoCloseable {
  private final int queueCapacity;
  private final int maximumSubscribers;
  private final Supplier<List<MarketDataSnapshot>> committedBootstrap;
  private final List<Subscriber> subscribers = new CopyOnWriteArrayList<>();
  private final AtomicBoolean closed = new AtomicBoolean();

  /** Sets bounded per-stream work, subscriber count and the PG-committed bootstrap reader. */
  public UnifiedSnapshotSubscriptions(int queueCapacity, int maximumSubscribers,
      Supplier<List<MarketDataSnapshot>> committedBootstrap) {
    if (queueCapacity <= 0 || maximumSubscribers <= 0) {
      throw new IllegalArgumentException("Subscriber queue and count must be positive");
    }
    this.queueCapacity = queueCapacity;
    this.maximumSubscribers = maximumSubscribers;
    this.committedBootstrap = Objects.requireNonNull(committedBootstrap, "committed bootstrap");
  }

  synchronized Subscription subscribe(Set<String> symbols,
      StreamObserver<MarketDataSnapshot> observer) {
    final Set<String> selection = Set.copyOf(Objects.requireNonNull(symbols, "symbols"));
    if (selection.stream().anyMatch(String::isBlank)) {
      throw new IllegalArgumentException("Market Data symbol must not be blank");
    }
    if (closed.get() || subscribers.size() >= maximumSubscribers) {
      throw new IllegalStateException("Market Data subscriptions are closed or full");
    }
    final var subscriber = new Subscriber(selection, Objects.requireNonNull(observer, "observer"));
    // Register BEFORE querying PG: every later commit can be queued while bootstrap runs.
    subscribers.add(subscriber);
    subscriber.start();
    return subscriber;
  }

  /** Attempts one nonblocking complete-Snapshot delivery to each matching active subscriber. */
  public void publish(MarketDataSnapshot snapshot) {
    Objects.requireNonNull(snapshot, "snapshot");
    if (!snapshot.getIsSnapshot() || snapshot.getInstrumentSequence() <= 0) {
      throw new IllegalArgumentException("Complete sequenced Snapshot is required");
    }
    for (var subscriber : subscribers) {
      if (subscriber.matches(snapshot) && !subscriber.offer(snapshot)) {
        subscriber.stop(new IllegalStateException("slow market-data subscriber queue is full"));
      }
    }
  }

  @Override
  public synchronized void close() {
    shutdown(null);
  }

  /** Waits for all owned deliveries and terminal callbacks after closing registration. */
  void awaitTermination(Duration timeout) throws InterruptedException {
    Objects.requireNonNull(timeout, "termination timeout");
    if (!closed.get() || timeout.isZero() || timeout.isNegative()) {
      throw new IllegalStateException("Close subscriptions before awaiting termination");
    }
    final long deadline = System.nanoTime() + timeout.toNanos();
    for (var subscriber : subscribers) {
      final long remaining = Math.max(0L, deadline - System.nanoTime());
      if (!subscriber.thread.join(Duration.ofNanos(remaining))) {
        throw new IllegalStateException("Market Data subscriber did not terminate");
      }
    }
  }

  /** Permanently fails every live stream so clients can rebootstrap on a new source generation. */
  void fail(Throwable cause) {
    shutdown(Objects.requireNonNull(cause, "source failure"));
  }

  private synchronized void shutdown(Throwable cause) {
    if (closed.compareAndSet(false, true)) {
      for (var subscriber : subscribers) {
        subscriber.stop(cause);
      }
    }
  }

  /** Idempotent stream cancellation handle. */
  @FunctionalInterface
  interface Subscription extends AutoCloseable {
    @Override
    void close();
  }

  private record Termination(Throwable cause) {}

  private final class Subscriber implements Subscription {
    private final Set<String> selection;
    private final StreamObserver<MarketDataSnapshot> observer;
    private final ArrayBlockingQueue<MarketDataSnapshot> queue =
        new ArrayBlockingQueue<>(queueCapacity);
    private final Map<String, Long> sequences = new HashMap<>();
    private final Semaphore ready = new Semaphore(0);
    private final AtomicReference<Termination> termination = new AtomicReference<>();
    private final Thread thread = Thread.ofVirtual()
        .name("unified-market-data-subscriber").unstarted(this::deliverLoop);

    private Subscriber(Set<String> selection, StreamObserver<MarketDataSnapshot> observer) {
      this.selection = selection;
      this.observer = observer;
      if (observer instanceof ServerCallStreamObserver<?> grpc) {
        grpc.setOnReadyHandler(this::signalReady);
      }
    }

    private boolean matches(MarketDataSnapshot snapshot) {
      return selection.isEmpty() || selection.contains(snapshot.getSymbol())
          || selection.contains(snapshot.getVenueMic() + ":" + snapshot.getSymbol());
    }

    private boolean offer(MarketDataSnapshot snapshot) {
      return termination.get() != null || queue.offer(snapshot);
    }

    private void start() {
      thread.start();
    }

    private synchronized void signalReady() {
      if (ready.availablePermits() == 0) {
        ready.release();
      }
    }

    private void deliverLoop() {
      try {
        for (var snapshot : committedBootstrap.get()) {
          if (termination.get() != null) {
            break;
          }
          if (matches(snapshot)) {
            deliver(snapshot);
          }
        }
        while (termination.get() == null) {
          deliver(queue.take());
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      } catch (RuntimeException failed) {
        termination.compareAndSet(null, new Termination(failed));
      } finally {
        final var stopped = termination.updateAndGet(
            current -> current == null ? new Termination(null) : current);
        Thread.interrupted();
        try {
          if (stopped.cause() == null) {
            observer.onCompleted();
          } else {
            observer.onError(stopped.cause());
          }
        } finally {
          subscribers.remove(this);
        }
      }
    }

    private void deliver(MarketDataSnapshot snapshot) throws InterruptedException {
      final String key = snapshot.getVenueMic() + ":" + snapshot.getSymbol();
      final long sequence = snapshot.getInstrumentSequence();
      if (termination.get() != null || sequence <= sequences.getOrDefault(key, 0L)) {
        return;
      }
      if (observer instanceof ServerCallStreamObserver<?> grpc) {
        while (termination.get() == null && !grpc.isReady()) {
          ready.acquire();
        }
      }
      if (termination.get() == null) {
        observer.onNext(snapshot);
        sequences.put(key, sequence);
      }
    }

    private void stop(Throwable cause) {
      if (termination.compareAndSet(null, new Termination(cause))) {
        thread.interrupt();
      }
    }

    @Override
    public void close() {
      stop(null);
    }
  }
}
