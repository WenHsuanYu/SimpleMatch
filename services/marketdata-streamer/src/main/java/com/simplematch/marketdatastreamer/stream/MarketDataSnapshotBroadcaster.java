package com.simplematch.marketdatastreamer.stream;

import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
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
 * Broadcasts complete market-data snapshots to symbol-filtered subscribers.
 *
 * <p>Each subscriber registers before reading committed snapshots and uses a bounded live queue
 * and a dedicated daemon delivery loop. A per-instrument watermark prevents queued updates from
 * regressing the bootstrap. All client callbacks run on the delivery loop, not the publisher.
 */
public final class MarketDataSnapshotBroadcaster
    implements AutoCloseable, MarketDataSnapshotPublisher, MarketDataSnapshotSubscriptionSource {
  private final int queueCapacity;
  private final int maximumSubscribers;
  private final Supplier<List<MarketDataSnapshot>> bootstrap;
  private final List<Subscriber> subscribers = new CopyOnWriteArrayList<>();
  private final Object subscriberLock = new Object();
  private final AtomicBoolean closed = new AtomicBoolean();

  /** Creates a broadcaster with the supplied per-subscriber queue capacity. */
  public MarketDataSnapshotBroadcaster(int queueCapacity) {
    this(queueCapacity, 256);
  }

  /** Creates a broadcaster with bounded per-subscriber queues and subscriber count. */
  public MarketDataSnapshotBroadcaster(int queueCapacity, int maximumSubscribers) {
    this(queueCapacity, maximumSubscribers, List::of);
  }

  /** Creates a broadcaster that bootstraps subscriptions from committed complete snapshots. */
  public MarketDataSnapshotBroadcaster(
      int queueCapacity, int maximumSubscribers, Supplier<List<MarketDataSnapshot>> bootstrap) {
    if (queueCapacity <= 0) {
      throw new IllegalArgumentException("queueCapacity must be positive");
    }
    if (maximumSubscribers <= 0) {
      throw new IllegalArgumentException("maximumSubscribers must be positive");
    }
    this.queueCapacity = queueCapacity;
    this.maximumSubscribers = maximumSubscribers;
    this.bootstrap = Objects.requireNonNull(bootstrap, "bootstrap");
  }

  /**
   * Registers a client for complete snapshots whose venue/symbol key is selected by the request.
   * An empty selection means every public instrument.
   *
   * @param venueSymbols selected keys in the form {@code venueMic:symbol}
   * @param observer client stream observer
   * @return a handle that requests termination on the subscriber's delivery loop
   */
  @Override
  public MarketDataSnapshotSubscription subscribe(
      Set<String> venueSymbols, StreamObserver<MarketDataSnapshot> observer) {
    if (closed.get()) {
      throw new IllegalStateException(
          "The Market Data broadcaster does not accept new subscriptions after close");
    }
    final Set<String> selected = validateSymbols(venueSymbols);
    final Subscriber subscriber = new Subscriber(selected, observer);
    synchronized (subscriberLock) {
      if (closed.get()) {
        throw new IllegalStateException(
            "The Market Data broadcaster does not accept new subscriptions after close");
      }
      if (subscribers.size() >= maximumSubscribers) {
        throw new IllegalArgumentException(
            "The Market Data broadcaster has reached its subscriber limit");
      }
      subscribers.add(subscriber);
      subscriber.start();
      return () -> subscriber.stop(null);
    }
  }

  /** Publishes one complete snapshot without waiting for any subscriber. */
  @Override
  public void publish(MarketDataSnapshot snapshot) {
    Objects.requireNonNull(snapshot, "snapshot");
    if (!snapshot.getIsSnapshot()) {
      throw new IllegalArgumentException("market-data stream accepts complete snapshots only");
    }
    for (Subscriber subscriber : subscribers) {
      if (subscriber.matches(snapshot) && !subscriber.offer(snapshot)) {
        subscriber.stop(
            new IllegalStateException("slow market-data subscriber exceeded queue capacity"));
      }
    }
  }

  @Override
  public void close() {
    if (closed.compareAndSet(false, true)) {
      final List<Subscriber> closing;
      synchronized (subscriberLock) {
        closing = new ArrayList<>(subscribers);
        subscribers.clear();
      }
      for (Subscriber subscriber : closing) {
        subscriber.stop(null);
      }
    }
  }

  private static Set<String> validateSymbols(Set<String> venueSymbols) {
    final Set<String> selected = Set.copyOf(Objects.requireNonNull(venueSymbols, "venueSymbols"));
    selected.forEach(
        symbol -> {
          if (symbol.isBlank()) {
            throw new IllegalArgumentException("market-data symbol must not be blank");
          }
        });
    return selected;
  }

  private record Termination(Throwable failure) {}

  private final class Subscriber {
    private final Set<String> selected;
    private final StreamObserver<MarketDataSnapshot> observer;
    private final ArrayBlockingQueue<MarketDataSnapshot> queue;
    private final AtomicReference<Termination> termination = new AtomicReference<>();
    private final Map<String, Long> deliveredSequences = new HashMap<>();
    private final Semaphore readinessSignal = new Semaphore(0);
    private final Thread deliveryThread;

    private Subscriber(
        Set<String> selected,
        StreamObserver<MarketDataSnapshot> observer) {
      this.selected = selected;
      this.observer = Objects.requireNonNull(observer, "observer");
      this.queue = new ArrayBlockingQueue<>(queueCapacity);
      this.deliveryThread = new Thread(this::run, "market-data-stream-subscriber");
      deliveryThread.setDaemon(true);
      if (observer instanceof ServerCallStreamObserver<?> grpcObserver) {
        grpcObserver.setOnReadyHandler(this::signalReady);
      }
    }

    private boolean matches(MarketDataSnapshot snapshot) {
      final String venueSymbol = instrumentKey(snapshot);
      return selected.isEmpty()
          || selected.contains(venueSymbol)
          || selected.contains(snapshot.getSymbol());
    }

    private boolean offer(MarketDataSnapshot snapshot) {
      return termination.get() != null || queue.offer(snapshot);
    }

    private void start() {
      deliveryThread.start();
    }

    /** Loads the durable view outside the live queue, then drains queued live updates. */
    private void run() {
      try {
        if (termination.get() == null) {
          for (MarketDataSnapshot snapshot : bootstrap.get()) {
            if (termination.get() != null) {
              break;
            }
            if (matches(snapshot)) {
              deliver(snapshot);
            }
          }
        }
        while (termination.get() == null) {
          deliver(queue.take());
        }
      } catch (InterruptedException interrupted) {
        stop(interrupted);
      } catch (RuntimeException failure) {
        stop(failure);
      } finally {
        finish();
      }
    }

    private void deliver(MarketDataSnapshot snapshot) throws InterruptedException {
      final String key = instrumentKey(snapshot);
      final long sequence = snapshot.getInstrumentSequence();
      if (termination.get() == null && sequence > deliveredSequences.getOrDefault(key, 0L)) {
        awaitReady();
        if (termination.get() == null) {
          observer.onNext(snapshot);
          deliveredSequences.put(key, sequence);
        }
      }
    }

    /** Keeps gRPC transport backpressure on this subscriber's delivery thread. */
    private void awaitReady() throws InterruptedException {
      if (observer instanceof ServerCallStreamObserver<?> grpcObserver) {
        while (termination.get() == null && !grpcObserver.isReady()) {
          readinessSignal.acquire();
        }
      }
    }

    /** Coalesces readiness notifications into at most one pending permit. */
    private synchronized void signalReady() {
      if (readinessSignal.availablePermits() == 0) {
        readinessSignal.release();
      }
    }

    private void stop(Throwable failure) {
      if (termination.compareAndSet(null, new Termination(failure))
          && !deliveryThread.equals(Thread.currentThread())) {
        deliveryThread.interrupt();
      }
    }

    /** Releases the bulkhead slot only after the delivery loop and terminal callback have ended. */
    private void finish() {
      try {
        final Termination stopped = termination.updateAndGet(
            current -> current == null ? new Termination(null) : current);
        // An interrupt is a wake-up signal, not a requirement on observer callbacks.
        Thread.interrupted();
        if (stopped.failure() == null) {
          observer.onCompleted();
        } else {
          observer.onError(stopped.failure());
        }
      } finally {
        subscribers.remove(this);
      }
    }
  }

  private static String instrumentKey(MarketDataSnapshot snapshot) {
    return snapshot.getVenueMic() + ":" + snapshot.getSymbol();
  }
}
