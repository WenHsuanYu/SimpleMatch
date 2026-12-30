package com.simplematch.quickfixgateway.health;

import java.util.concurrent.atomic.AtomicBoolean;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/** Runs startup recovery before the QuickFIX acceptor starts accepting client traffic. */
public final class GatewayStartupLifecycle implements SmartLifecycle {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(GatewayStartupLifecycle.class);

  private final String ownerId;
  private final GatewayStartupRecovery startupRecovery;
  private final GatewayStartupState startupState;

  private final AtomicBoolean running = new AtomicBoolean();

  /** Creates the lifecycle that coordinates owner-scoped startup recovery. */
  public GatewayStartupLifecycle(
      String ownerId,
      GatewayStartupRecovery startupRecovery,
      GatewayStartupState startupState) {
    this.ownerId = ownerId;
    this.startupRecovery = startupRecovery;
    this.startupState = startupState;
  }

  @Override
  public void start() {
    if (running.get()) {
      return;
    }

    startupState.markRecovering();
    try {
      final int replayedRecords = startupRecovery.recoverPendingIntents();
      startupState.markReady(replayedRecords);
      running.set(true);
      LOGGER.info(
          "Gateway completed startup WAL recovery. owner_id={} replayed_wal_records={}",
          ownerId,
          replayedRecords);
    } catch (Exception e) {
      startupState.markFailed(e);
      throw new IllegalStateException(
          "Gateway startup WAL recovery failed. owner_id=" + ownerId, e);
    }
  }

  @Override
  public void stop() {
    running.set(false);
  }

  @Override
  public void stop(@NonNull Runnable callback) {
    stop();
    callback.run();
  }

  @Override
  public boolean isRunning() {
    return running.get();
  }

  @Override
  public boolean isAutoStartup() {
    return true;
  }

  @Override
  public int getPhase() {
    return -100;
  }
}
