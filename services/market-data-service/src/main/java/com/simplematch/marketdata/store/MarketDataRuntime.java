package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.GrpcMarketDataServer.TlsIdentity;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import io.micrometer.observation.ObservationRegistry;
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
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * Owns the single Kafka poll thread, committed Snapshot subscriptions, and mTLS listener.
 *
 * <p>The listener is not exposed until all selected Kafka partitions are assigned and their
 * retained history has been reconciled against PostgreSQL. Fatal source failures terminate
 * this runtime; no automatic offset reset or listener restart is attempted.
 */
final class MarketDataRuntime implements AutoCloseable {
  /** Tunable Kafka polling, verification polling, batch size, and shutdown stop budgets. */
  record Polling(
      Duration pollTimeout, Duration verificationPollTimeout, int maxPollRecords,
      Duration stopTimeout) {
    static final Polling DEFAULT = new Polling(
        Duration.ofMillis(250), Duration.ofMillis(200), 50, Duration.ofSeconds(60));

    Polling {
      requirePositive(pollTimeout, "poll timeout");
      requirePositive(verificationPollTimeout, "verification poll timeout");
      requirePositive(stopTimeout, "stop timeout");
      if (maxPollRecords < 1) {
        throw new IllegalArgumentException("max poll records must be positive");
      }
    }
  }

  /** Kafka transport coordinates, proof timeout, and polling budgets. */
  record KafkaConnection(
      String bootstrap, String groupId, Duration proofTimeout, Polling polling) {
    KafkaConnection(String bootstrap, String groupId, Duration proofTimeout) {
      this(bootstrap, groupId, proofTimeout, Polling.DEFAULT);
    }

    KafkaConnection {
      if (Objects.requireNonNull(bootstrap, "bootstrap").isBlank()
          || Objects.requireNonNull(groupId, "consumer group").isBlank()
          || Objects.requireNonNull(proofTimeout, "proof timeout").isNegative()
          || proofTimeout.isZero()) {
        throw new IllegalArgumentException(
            "Market Data source connection and timeout are required");
      }
      Objects.requireNonNull(polling, "polling");
    }
  }

  /** Source identity and bounded verification settings for one pinned generation. */
  record Source(
      KafkaConnection kafka,
      Generation generation,
      String matchingImage,
      Path marketReferencePath) {
    Source(KafkaConnection kafka, Generation generation, String matchingImage) {
      this(kafka, generation, matchingImage, null);
    }

    Source {
      Objects.requireNonNull(kafka, "kafka");
      Objects.requireNonNull(generation, "generation");
      if (matchingImage == null || !matchingImage.matches("sha256:[0-9a-f]{64}")) {
        throw new IllegalArgumentException("Matching image identity must be pinned");
      }
    }

    String bootstrap() {
      return kafka.bootstrap();
    }

    String groupId() {
      return kafka.groupId();
    }

    Duration proofTimeout() {
      return kafka.proofTimeout();
    }

    Polling polling() {
      return kafka.polling();
    }
  }

  /** Bounded per-subscriber queue capacity and concurrent subscriber limit. */
  record SubscriberBudget(int queueCapacity, int maximumSubscribers) {
    SubscriberBudget {
      if (queueCapacity < 1 || maximumSubscribers < 1) {
        throw new IllegalArgumentException("Invalid Market Data subscriber budget");
      }
    }
  }

  /** One client-authenticated endpoint and bounded subscriber budget. */
  record Listener(
      int port, TlsIdentity tls, SubscriberBudget budget, Duration shutdownTimeout) {
    Listener(int port, TlsIdentity tls, SubscriberBudget budget) {
      this(port, tls, budget, GrpcMarketDataServer.DEFAULT_SHUTDOWN_TIMEOUT);
    }

    Listener {
      if (port < 0 || port > 65535) {
        throw new IllegalArgumentException("Invalid Market Data gRPC listener port");
      }
      Objects.requireNonNull(tls, "tls");
      Objects.requireNonNull(budget, "budget");
      requirePositive(shutdownTimeout, "gRPC shutdown timeout");
    }
  }

  /** Grouped PostgreSQL transaction and statement/query timeout policy. */
  record DatabaseTimeouts(JdbcTransactionDeadline transactionDeadline, Duration queryTimeout) {
    static final DatabaseTimeouts DEFAULT = new DatabaseTimeouts(
        JdbcTransactionDeadline.DEFAULT, JdbcTransactionDeadline.DEFAULT_QUERY_TIMEOUT);

    DatabaseTimeouts {
      Objects.requireNonNull(transactionDeadline, "transactionDeadline");
      requirePositive(queryTimeout, "query timeout");
    }
  }

  /** Fluent builder for starting an immutable Market Data runtime without a parameter bag. */
  static final class Builder {
    private final Source source;
    private final Listener listener;
    private final DataSourceTransactionManager transactions;
    private DatabaseTimeouts databaseTimeouts = DatabaseTimeouts.DEFAULT;
    private Duration startupTimeout = Duration.ofMinutes(2);
    private ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    private Builder(
        Source source, Listener listener, DataSourceTransactionManager transactions) {
      this.source = Objects.requireNonNull(source, "source");
      this.listener = Objects.requireNonNull(listener, "listener");
      this.transactions = Objects.requireNonNull(transactions, "transactions");
    }

    Builder databaseTimeouts(DatabaseTimeouts value) {
      this.databaseTimeouts = Objects.requireNonNull(value, "databaseTimeouts");
      return this;
    }

    Builder startupTimeout(Duration value) {
      requirePositive(value, "Startup timeout");
      this.startupTimeout = value;
      return this;
    }

    Builder observationRegistry(ObservationRegistry value) {
      this.observationRegistry = Objects.requireNonNull(value, "observationRegistry");
      return this;
    }

    MarketDataRuntime start() {
      final var runtime = new MarketDataRuntime(this);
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
  }

  private final Source source;
  private final Listener listener;
  private final DataSourceTransactionManager transactions;
  private final DatabaseTimeouts databaseTimeouts;
  private final ObservationRegistry observationRegistry;
  private final DataSource database;
  private final AtomicBoolean stopping = new AtomicBoolean();
  private final AtomicReference<KafkaSourceReader> activeReader = new AtomicReference<>();
  private final AtomicReference<GrpcMarketDataServer> grpcServer = new AtomicReference<>();
  private final CompletableFuture<Integer> readyPort = new CompletableFuture<>();
  private final Thread thread = Thread.ofVirtual()
      .name("market-data-service-source").unstarted(this::run);
  private final AtomicReference<Throwable> failure = new AtomicReference<>();

  private MarketDataRuntime(Builder builder) {
    this.source = builder.source;
    this.listener = builder.listener;
    this.transactions = builder.transactions;
    this.databaseTimeouts = builder.databaseTimeouts;
    this.observationRegistry = builder.observationRegistry;
    this.database = builder.transactions.getDataSource();
  }

  private static void requirePositive(Duration duration, String name) {
    if (duration == null || duration.isZero() || duration.isNegative()) {
      throw new IllegalArgumentException(name + " must be positive");
    }
  }

  /** Creates a builder over the three mandatory collaborators for one runtime instance. */
  static Builder builder(
      Source source, Listener listener, DataSourceTransactionManager transactions) {
    return new Builder(source, listener, transactions);
  }

  /** Starts after retained source proof and exclusive Kafka assignment with default DB timeouts. */
  static MarketDataRuntime start(Source source, Listener listener,
      DataSourceTransactionManager transactions, Duration startupTimeout) {
    return builder(source, listener, transactions)
        .startupTimeout(startupTimeout)
        .start();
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
        "Market Data source startup failed before authenticated gRPC became available", failure);
    try {
      close();
    } catch (RuntimeException cleanup) {
      unavailable.addSuppressed(cleanup);
    }
    return unavailable;
  }

  private void run() {
    SnapshotSubscriptionHub subscriptions = null;
    try {
      try (var identity = database.getConnection()) {
        MarketDataApplication.requireRuntimePrincipal(identity, databaseTimeouts.queryTimeout());
      }
      SourceGenerationBootstrap.pinIfAbsent(
          source, transactions, databaseTimeouts.transactionDeadline(),
          databaseTimeouts.queryTimeout());
      if (stopping.get()) {
        return;
      }
      final PublicReferenceCatalog referenceCatalog = source.marketReferencePath() == null
          ? null
          : PublicReferenceCatalog.load(
              source.marketReferencePath(), source.generation(), database,
              databaseTimeouts.queryTimeout());
      final var snapshotStore = new JdbcBookSnapshotStore(
          database, source.generation(), databaseTimeouts.queryTimeout());
      subscriptions = new SnapshotSubscriptionHub(
          listener.budget().queueCapacity(),
          listener.budget().maximumSubscribers(),
          () -> snapshotStore.loadCommittedWithPreTrade(referenceCatalog));
      runReader(subscriptions, snapshotStore, referenceCatalog);
    } catch (Exception | Error failed) {
      failure.set(failed);
      if (!stopping.get()) {
        readyPort.completeExceptionally(failed);
        if (subscriptions != null) {
          subscriptions.failAll(failed);
        }
      }
    } finally {
      Thread.interrupted();
      if (subscriptions != null) {
        subscriptions.close();
      }
      readyPort.completeExceptionally(
          new IllegalStateException("Market Data source stopped before becoming ready"));
    }
  }

  private void runReader(
      SnapshotSubscriptionHub subscriptions,
      JdbcBookSnapshotStore snapshotStore,
      PublicReferenceCatalog referenceCatalog) throws Exception {
    final var reader =
        KafkaSourceReader.builder(source, transactions, subscriptions)
            .transactionDeadline(databaseTimeouts.transactionDeadline())
            .observationRegistry(observationRegistry)
            .build();
    try (reader) {
      activeReader.set(reader);
      try {
        reader.start();
        boolean verified = false;
        while (!stopping.get() && !verified) {
          verified = reader.prepareVerifiedAssignment(source.polling().pollTimeout());
        }
        if (!stopping.get()) {
          serveVerifiedReader(reader, subscriptions, snapshotStore, referenceCatalog);
        }
      } catch (WakeupException cancelled) {
        // Never treat a concurrent publication or cleanup failure as a clean cancellation.
        if (!stopping.get() || cancelled.getSuppressed().length != 0) {
          throw cancelled;
        }
      } finally {
        // Cancellation must not interrupt Kafka close.
        Thread.interrupted();
      }
    } finally {
      activeReader.set(null);
    }
  }

  private void serveVerifiedReader(
      KafkaSourceReader reader,
      SnapshotSubscriptionHub subscriptions,
      JdbcBookSnapshotStore snapshotStore,
      PublicReferenceCatalog referenceCatalog)
      throws Exception {
    final Duration queryTimeout = databaseTimeouts.queryTimeout();
    final var tradeHistory = new JdbcTradeHistoryStore(database, queryTimeout);
    final var candleQueries = new JdbcCandleQueryStore(database, tradeHistory, queryTimeout);
    final var service = GrpcMarketDataService.builder(subscriptions)
        .tradeHistory(tradeHistory)
        .candleQueries(candleQueries)
        .snapshotStore(snapshotStore)
        .referenceCatalog(referenceCatalog)
        .build();
    final var grpc = GrpcMarketDataServer.builder(listener.tls(), subscriptions)
        .port(listener.port())
        .service(service)
        .observationRegistry(observationRegistry)
        .shutdownTimeout(listener.shutdownTimeout())
        .start();
    grpcServer.set(grpc);
    readyPort.complete(grpc.port());
    try {
      while (!stopping.get()) {
        reader.pollAndApply(source.polling().pollTimeout());
      }
    } finally {
      // Keep the authenticated gRPC server open on live consumer failure so finalized historical
      // queries remain available until MarketDataRuntime.close() shuts down the process.
      Thread.interrupted();
    }
  }

  /** Actual bound port, available only after the mTLS server has started. */
  int port() {
    return readyPort.join();
  }

  /** Waits for the sole worker and propagates a fatal Kafka/PG or gRPC runtime error. */
  void awaitTermination() throws InterruptedException {
    thread.join();
    final Throwable failed = failure.get();
    if (failed != null) {
      throw new IllegalStateException("Market Data source stopped after a fatal failure", failed);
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
      if (!thread.join(source.polling().stopTimeout())) {
        throw new IllegalStateException("Market Data source worker did not terminate after stop");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while stopping Market Data source", interrupted);
    } finally {
      final var grpc = grpcServer.getAndSet(null);
      if (grpc != null) {
        grpc.close();
      }
    }
  }
}
