package com.simplematch.marketdataprojection.unified.rebuild;

import com.simplematch.marketdataprojection.unified.grpc.UnifiedMarketDataGrpcServer;
import com.simplematch.marketdatastreamer.stream.MarketDataSnapshotBroadcaster;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

/** Stops the original source writer and closes all old-generation public stream entry points. */
public final class UnifiedMarketDataRebuildQuiescence {
  private static final String LISTENER_ID = "unified-market-data";
  private static final Duration STOP_CONFIRMATION_TIMEOUT = Duration.ofSeconds(30);

  private final KafkaListenerEndpointRegistry registry;
  private final MarketDataSnapshotBroadcaster broadcaster;
  private final UnifiedMarketDataGrpcServer grpcServer;
  private boolean attempted;

  /** Binds the real Unified source listener and public transport lifecycles. */
  public UnifiedMarketDataRebuildQuiescence(
      KafkaListenerEndpointRegistry registry,
      MarketDataSnapshotBroadcaster broadcaster,
      UnifiedMarketDataGrpcServer grpcServer) {
    this.registry = Objects.requireNonNull(registry, "registry");
    this.broadcaster = Objects.requireNonNull(broadcaster, "broadcaster");
    this.grpcServer = Objects.requireNonNull(grpcServer, "grpcServer");
  }

  /**
   * Waits for actual source-container stop notification; no guessed sleep or deadline can
   * authorize clearing the book while the old Kafka listener still holds source work.
   */
  public synchronized void quiesce() {
    if (attempted) {
      throw new IllegalStateException(
          "This Local Pod already attempted to stop the Unified source listener");
    }
    attempted = true;
    try {
      final MessageListenerContainer listener = registry.getListenerContainer(LISTENER_ID);
      if (listener == null) {
        throw new IllegalStateException("Unified source listener is not registered");
      }
      stopListener(listener, STOP_CONFIRMATION_TIMEOUT);
    } finally {
      try {
        broadcaster.close();
      } finally {
        grpcServer.stop();
      }
    }
    if (grpcServer.isRunning()) {
      throw new IllegalStateException("old Unified public gRPC server is still running");
    }
  }

  static void stopListener(MessageListenerContainer listener, Duration timeout) {
    Objects.requireNonNull(timeout, "stop confirmation timeout");
    if (timeout.isNegative() || timeout.isZero()) {
      throw new IllegalArgumentException("stop confirmation timeout must be positive");
    }
    if (!listener.isRunning()) {
      return;
    }
    awaitStopConfirmation(listener, timeout);
    if (listener.isRunning()) {
      throw new IllegalStateException("Unified source writer is still running after stop callback");
    }
  }

  private static void awaitStopConfirmation(MessageListenerContainer listener, Duration timeout) {
    final CountDownLatch stopped = new CountDownLatch(1);
    listener.stop(stopped::countDown);
    try {
      if (!stopped.await(timeout.toNanos(), TimeUnit.NANOSECONDS)) {
        throw new IllegalStateException(
            "The stop callback for the Unified source listener did not run before the deadline");
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "interrupted while waiting for Unified source writer to stop", interrupted);
    }
  }
}
