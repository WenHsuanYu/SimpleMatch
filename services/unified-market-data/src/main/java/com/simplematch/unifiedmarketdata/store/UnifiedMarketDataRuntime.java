package com.simplematch.unifiedmarketdata.store;

import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

/**
 * Owns the single Kafka poll thread, committed Snapshot subscriptions, and mTLS listener.
 *
 * <p>The listener is not exposed until all five Kafka partitions are assigned and their
 * retained history has been reconciled against PostgreSQL. Fatal source failures terminate
 * this runtime; no automatic offset reset, rebuild, or listener restart is attempted.
 */
final class UnifiedMarketDataRuntime implements AutoCloseable {
  /** Source identity and bounded verification settings for one Local generation. */
  record Source(String bootstrap, String groupId, Generation generation,
                String matchingImage, Duration proofTimeout) {
    Source {
      if (Objects.requireNonNull(bootstrap, "bootstrap").isBlank()
          || Objects.requireNonNull(groupId, "consumer group").isBlank()
          || Objects.requireNonNull(proofTimeout, "proof timeout").isNegative()
          || proofTimeout.isZero()) {
        throw new IllegalArgumentException("Unified source connection and timeout are required");
      }
      Objects.requireNonNull(generation, "generation");
      if (matchingImage == null || !matchingImage.matches("sha256:[0-9a-f]{64}")) {
        throw new IllegalArgumentException("Matching image identity must be pinned");
      }
    }
  }

  /** One client-authenticated endpoint and bounded subscriber budget. */
  record Listener(int port, Path certificate, Path privateKey, Path clientTrust,
                  int queueCapacity, int maximumSubscribers) {
    Listener {
      if (port < 0 || port > 65535 || queueCapacity < 1 || maximumSubscribers < 1) {
        throw new IllegalArgumentException("Invalid Unified gRPC listener budget or port");
      }
      Objects.requireNonNull(certificate, "server certificate");
      Objects.requireNonNull(privateKey, "server key");
      Objects.requireNonNull(clientTrust, "trusted client CA");
    }
  }

  private static final Duration POLL_TIMEOUT = Duration.ofMillis(250);
  private static final long STOP_TIMEOUT_MILLIS = 10_000L;
  private final Source source;
  private final Listener listener;
  private final DataSource database;
  private final AtomicBoolean stopping = new AtomicBoolean();
  private final AtomicReference<UnifiedKafkaSourceReader> activeReader = new AtomicReference<>();
  private final CompletableFuture<Integer> readyPort = new CompletableFuture<>();
  private final Thread thread = Thread.ofVirtual()
      .name("unified-market-data-source").unstarted(this::run);
  private volatile Throwable failure;

  private UnifiedMarketDataRuntime(Source source, Listener listener, DataSource database) {
    this.source = Objects.requireNonNull(source, "source");
    this.listener = Objects.requireNonNull(listener, "listener");
    this.database = Objects.requireNonNull(database, "runtime PostgreSQL DataSource");
  }

  /** Starts only after source history and exclusive five-partition ownership are proven. */
  static UnifiedMarketDataRuntime start(Source source, Listener listener, DataSource database,
      Duration startupTimeout) {
    if (Objects.requireNonNull(startupTimeout, "startup timeout").isZero()
        || startupTimeout.isNegative()) {
      throw new IllegalArgumentException("Startup timeout must be positive");
    }
    final var runtime = new UnifiedMarketDataRuntime(source, listener, database);
    runtime.thread.start();
    try {
      runtime.readyPort.get(startupTimeout.toMillis(), TimeUnit.MILLISECONDS);
      return runtime;
    } catch (InterruptedException interrupted) {
      throw runtime.stopInterruptedStartup(interrupted);
    } catch (ExecutionException | TimeoutException failed) {
      throw runtime.stopAfterFailedStartup(failed);
    }
  }

  private IllegalStateException stopInterruptedStartup(InterruptedException interrupted) {
    // Temporarily clear interruption so closing and joining cannot abort cleanup.
    Thread.interrupted();
    try {
      return stopAfterFailedStartup(interrupted);
    } finally {
      Thread.currentThread().interrupt();
    }
  }

  private IllegalStateException stopAfterFailedStartup(Exception failure) {
    final var unavailable = new IllegalStateException(
        "Unified source startup failed before authenticated gRPC became available", failure);
    try {
      close();
    } catch (RuntimeException cleanup) {
      unavailable.addSuppressed(cleanup);
    }
    return unavailable;
  }

  private void run() {
    UnifiedSnapshotSubscriptions subscriptions = null;
    try {
      UnifiedSourceStartup.verifyOrPin(source.bootstrap(), database,
          source.generation(), source.matchingImage(), source.proofTimeout());
      if (stopping.get()) {
        return;
      }
      subscriptions = new UnifiedSnapshotSubscriptions(listener.queueCapacity(),
          listener.maximumSubscribers(),
          new UnifiedCommittedSnapshots(database, source.generation())::load);
      runReader(subscriptions);
    } catch (Exception failed) {
      if (!stopping.get()) {
        failure = failed;
        readyPort.completeExceptionally(failed);
        if (subscriptions != null) {
          subscriptions.fail(failed);
        }
      }
    } finally {
      if (subscriptions != null) {
        subscriptions.close();
      }
      readyPort.completeExceptionally(
          new IllegalStateException("Unified source stopped before becoming ready"));
    }
  }

  private void runReader(UnifiedSnapshotSubscriptions subscriptions) throws Exception {
    final var reader = new UnifiedKafkaSourceReader(source.bootstrap(), source.groupId(),
        database, source.generation(), source.proofTimeout(), subscriptions);
    try (reader) {
      activeReader.set(reader);
      reader.start();
      UnifiedMarketDataGrpcServer grpc = null;
      try {
        boolean verified = false;
        while (!stopping.get() && !verified) {
          verified = reader.prepareVerifiedAssignment(POLL_TIMEOUT);
        }
        if (!stopping.get()) {
          grpc = UnifiedMarketDataGrpcServer.start(listener.port(), listener.certificate(),
              listener.privateKey(), listener.clientTrust(), subscriptions);
          readyPort.complete(grpc.port());
        }
        while (!stopping.get()) {
          reader.pollAndApply(POLL_TIMEOUT);
        }
      } finally {
        if (grpc != null) {
          grpc.close();
        }
        // A cancelled poll may leave the worker interrupt flag set; Kafka close must run.
        Thread.interrupted();
      }
    } finally {
      activeReader.set(null);
    }
  }

  /** Actual bound port, available only after the mTLS server has started. */
  int port() {
    return readyPort.join();
  }

  /** Waits for the sole worker and propagates a fatal Kafka/PG or gRPC runtime error. */
  void awaitTermination() throws InterruptedException {
    thread.join();
    if (failure != null) {
      throw new IllegalStateException("Unified source stopped after a fatal failure", failure);
    }
  }

  @Override
  public void close() {
    if (stopping.compareAndSet(false, true)) {
      final var reader = activeReader.get();
      if (reader != null) {
        reader.requestStop();
      } else {
        thread.interrupt();
      }
    }
    if (Thread.currentThread().equals(thread)) {
      return;
    }
    try {
      thread.join(STOP_TIMEOUT_MILLIS);
      if (thread.isAlive()) {
        throw new IllegalStateException("Unified source worker did not terminate after stop");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while stopping Unified source", interrupted);
    }
  }
}
