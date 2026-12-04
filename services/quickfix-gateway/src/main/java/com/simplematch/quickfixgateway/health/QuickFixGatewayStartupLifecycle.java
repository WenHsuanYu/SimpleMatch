package com.simplematch.quickfixgateway.health;

import java.util.concurrent.atomic.AtomicBoolean;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/** Runs startup recovery before the QuickFIX acceptor starts accepting client traffic. */
public final class QuickFixGatewayStartupLifecycle implements SmartLifecycle {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(QuickFixGatewayStartupLifecycle.class);

  private final String ownerId;
  private final QuickFixGatewayStartupRecovery startupRecovery;
  private final QuickFixGatewayStartupState startupState;

  private final AtomicBoolean running = new AtomicBoolean();

  /** Creates the lifecycle that coordinates owner-scoped startup recovery. */
  public QuickFixGatewayStartupLifecycle(
      String ownerId,
      QuickFixGatewayStartupRecovery startupRecovery,
      QuickFixGatewayStartupState startupState) {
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
      final int replayedRecords = startupRecovery.recover();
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
