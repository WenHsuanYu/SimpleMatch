package com.simplematch.marketdata.store;

import io.micrometer.context.ContextSnapshot;
import io.micrometer.context.ContextSnapshotFactory;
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
 * delivery thread with propagated Micrometer context, a bounded queue, and independent
 * instrument-sequence watermarks.
 */
public final class SnapshotSubscriptionHub implements AutoCloseable {
  private static final ContextSnapshotFactory CONTEXT_SNAPSHOT_FACTORY =
      ContextSnapshotFactory.builder().build();

  private final int queueCapacity;
  private final int maximumSubscribers;
  private final Supplier<List<BookSnapshot>> committedBootstrap;
  private final List<Subscriber> subscribers = new CopyOnWriteArrayList<>();
  private final AtomicBoolean closed = new AtomicBoolean();

  /** Sets bounded per-stream work, subscriber count and the PG-committed bootstrap reader. */
  public SnapshotSubscriptionHub(int queueCapacity, int maximumSubscribers,
      Supplier<List<BookSnapshot>> committedBootstrap) {
    if (queueCapacity <= 0 || maximumSubscribers <= 0) {
      throw new IllegalArgumentException("Subscriber queue and count must be positive");
    }
    this.queueCapacity = queueCapacity;
    this.maximumSubscribers = maximumSubscribers;
    this.committedBootstrap = Objects.requireNonNull(committedBootstrap, "committed bootstrap");
  }

  /** Transport-agnostic delivery sink implemented by the gRPC edge adapter. */
  public interface SnapshotSink {
    void onNext(BookSnapshot snapshot);

    void onError(Throwable cause);

    void onCompleted();

    default boolean isReady() {
      return true;
    }

    default void setOnReadyHandler(Runnable onReady) {}
  }

  synchronized Subscription subscribe(Set<String> symbols, SnapshotSink sink) {
    final Set<String> selection = Set.copyOf(Objects.requireNonNull(symbols, "symbols"));
    if (selection.stream().anyMatch(String::isBlank)) {
      throw new IllegalArgumentException("Market Data symbol must not be blank");
    }
    if (closed.get() || subscribers.size() >= maximumSubscribers) {
      throw new IllegalStateException("Market Data subscriptions are closed or full");
    }
    final var subscriber = new Subscriber(selection, Objects.requireNonNull(sink, "sink"));
    subscribers.add(subscriber);
    subscriber.start();
    return subscriber;
  }

  /** Returns true once live subscriptions have been closed or failed permanently. */
  boolean isClosed() {
    return closed.get();
  }

  /** Attempts one nonblocking complete-Snapshot delivery to each matching active subscriber. */
  public void publish(BookSnapshot snapshot) {
    Objects.requireNonNull(snapshot, "snapshot");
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
  void failAll(Throwable cause) {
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
    private final SnapshotSink sink;
    private final ArrayBlockingQueue<BookSnapshot> queue =
        new ArrayBlockingQueue<>(queueCapacity);
    private final Map<String, Long> sequences = new HashMap<>();
    private final Semaphore ready = new Semaphore(0);
    private final AtomicReference<Termination> termination = new AtomicReference<>();
    private final Thread thread;

    private Subscriber(Set<String> selection, SnapshotSink sink) {
      this.selection = selection;
      this.sink = sink;
      this.sink.setOnReadyHandler(this::signalReady);
      final ContextSnapshot callerContext = CONTEXT_SNAPSHOT_FACTORY.captureAll();
      this.thread = Thread.ofVirtual()
          .name("market-data-service-subscriber")
          .unstarted(callerContext.wrap(this::deliverLoop));
    }

    private boolean matches(BookSnapshot snapshot) {
      final var instrument = snapshot.instrument();
      return selection.isEmpty() || selection.contains(instrument.symbol())
          || selection.contains(instrument.qualifiedKey());
    }

    private boolean offer(BookSnapshot snapshot) {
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
            sink.onCompleted();
          } else {
            sink.onError(stopped.cause());
          }
        } finally {
          subscribers.remove(this);
        }
      }
    }

    private void deliver(BookSnapshot snapshot) throws InterruptedException {
      final String key = snapshot.instrument().qualifiedKey();
      final long sequence = snapshot.instrumentSequence();
      if (termination.get() != null || sequence <= sequences.getOrDefault(key, -1L)) {
        return;
      }
      while (termination.get() == null && !sink.isReady()) {
        ready.acquire();
      }
      if (termination.get() == null) {
        sink.onNext(snapshot);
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
