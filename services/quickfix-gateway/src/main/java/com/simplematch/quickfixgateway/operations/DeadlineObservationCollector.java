package com.simplematch.quickfixgateway.operations;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Enforces one wall-clock deadline over a complete infrastructure observation attempt. */
public final class DeadlineObservationCollector
    implements ObservationCollector {
  private final ObservationCollector delegate;
  private final Executor executor;
  private final Duration deadline;

  /** Creates the fail-closed total-deadline decorator. */
  public DeadlineObservationCollector(
      ObservationCollector delegate, Executor executor, Duration deadline) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
    this.executor = Objects.requireNonNull(executor, "executor");
    this.deadline = Objects.requireNonNull(deadline, "deadline");
  }

  @Override
  public TradingSystemObservation collect() {
    final FutureTask<TradingSystemObservation> pending = new FutureTask<>(delegate::collect);
    executor.execute(pending);
    try {
      return pending.get(deadline.toNanos(), TimeUnit.NANOSECONDS);
    } catch (InterruptedException failure) {
      pending.cancel(true);
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Live trading-system observation was interrupted", failure);
    } catch (ExecutionException failure) {
      final Throwable cause = failure.getCause();
      if (cause instanceof RuntimeException runtimeFailure) {
        throw runtimeFailure;
      }
      throw new IllegalStateException("Live trading-system observation failed", cause);
    } catch (TimeoutException failure) {
      pending.cancel(true);
      throw new IllegalStateException(
          "Live trading-system observation exceeded its deadline", failure);
    }
  }
}
