package com.simplematch.quickfixgateway.operations;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Consumer;
import lombok.extern.log4j.Log4j2;

/**
 * Coordinates one process-local request for Risk-owned trading-session closure.
 *
 * <p>The first usable trading-session identity is pinned for the lifetime of the close request.
 * Callers claim an attempt while synchronized, execute the remote gRPC call outside any lock, and
 * then record the outcome.
 */
@Log4j2
final class TradingSessionCloseCoordinator {
  private static final int MAX_ATTEMPTS = 5;
  private static final Duration RETRY_INTERVAL = Duration.ofSeconds(2);

  private final TradingSessionClosePort closePort;
  private final Consumer<Instant> durableCloseMarker;
  private String tradingSessionId;
  private int attempts;
  private Instant nextAttemptAt = Instant.MIN;
  private boolean inFlight;
  private boolean complete;
  private boolean failed;
  private boolean retryFailureReported;

  TradingSessionCloseCoordinator(TradingSessionClosePort closePort) {
    this(closePort, requestedAt -> {});
  }

  private TradingSessionCloseCoordinator(
      TradingSessionClosePort closePort, Consumer<Instant> durableCloseMarker) {
    this.closePort =
        OperationalStatusValidation.required(closePort, "tradingSessionClosePort");
    this.durableCloseMarker = Objects.requireNonNull(durableCloseMarker, "durableCloseMarker");
  }

  TradingSessionCloseCoordinator withDurableCloseMarker(Consumer<Instant> marker) {
    return new TradingSessionCloseCoordinator(closePort, marker);
  }

  void recordCloseRequested(Instant requestedAt) {
    durableCloseMarker.accept(requestedAt);
  }

  /** Claims a remote close attempt without executing network I/O under the caller's lock. */
  CloseAttempt claimAttempt(TradingSystemStatus status, Instant now) {
    pinTradingSession(status);
    if (!canAttempt(now)) {
      return null;
    }
    inFlight = true;
    attempts++;
    return new CloseAttempt(tradingSessionId, attempts, now);
  }

  /** Executes the remote Risk close RPC outside any in-memory state lock. */
  RuntimeException executeRemote(CloseAttempt attempt) {
    try {
      closePort.close(attempt.tradingSessionId());
      return null;
    } catch (RuntimeException failure) {
      return failure;
    }
  }

  /** Records the outcome of a previously claimed remote close attempt. */
  void finishAttempt(CloseAttempt attempt, RuntimeException failure) {
    inFlight = false;
    if (failure == null) {
      recordAcceptedClose(attempt);
    } else if (failure instanceof RetryableTradingSessionCloseException retryableFailure) {
      recordRetryableFailure(attempt, retryableFailure);
    } else {
      recordPermanentFailure(attempt, failure);
    }
  }

  private void pinTradingSession(TradingSystemStatus status) {
    if (tradingSessionId == null && status.identity().isPresent()) {
      tradingSessionId = status.identity().orElseThrow().tradingSessionId();
    }
  }

  private boolean canAttempt(Instant now) {
    return tradingSessionId != null
        && !inFlight
        && !complete
        && !failed
        && !now.isBefore(nextAttemptAt);
  }

  private void recordAcceptedClose(CloseAttempt attempt) {
    complete = true;
    if (retryFailureReported && log.isInfoEnabled()) {
      log.info(
          "Risk accepted the trading-session close after a retry. tradingSessionId={}, attempts={}",
          attempt.tradingSessionId(),
          attempt.attemptNumber());
    }
  }

  private void recordRetryableFailure(
      CloseAttempt attempt, RetryableTradingSessionCloseException retryableFailure) {
    reportInitialRetryableFailure(attempt, retryableFailure);
    if (attempts >= MAX_ATTEMPTS) {
      failed = true;
      if (log.isErrorEnabled()) {
        log.error(
            "Risk trading-session close failed after all retry attempts. "
                + "tradingSessionId={}, attempts={}",
            attempt.tradingSessionId(),
            attempt.attemptNumber(),
            retryableFailure);
      }
      return;
    }
    nextAttemptAt = attempt.startedAt().plus(RETRY_INTERVAL);
  }

  private void reportInitialRetryableFailure(
      CloseAttempt attempt, RetryableTradingSessionCloseException retryableFailure) {
    if (retryFailureReported) {
      return;
    }
    if (log.isWarnEnabled()) {
      log.warn(
          "Risk trading-session close is pending. Gateway admission remains closed. "
              + "tradingSessionId={}, attempt={}",
          attempt.tradingSessionId(),
          attempt.attemptNumber(),
          retryableFailure);
    }
    retryFailureReported = true;
  }

  private void recordPermanentFailure(CloseAttempt attempt, RuntimeException permanentFailure) {
    failed = true;
    if (log.isErrorEnabled()) {
      log.error(
          "Risk trading-session close failed permanently. Gateway admission remains closed. "
              + "tradingSessionId={}",
          attempt.tradingSessionId(),
          permanentFailure);
    }
  }

  record CloseAttempt(String tradingSessionId, int attemptNumber, Instant startedAt) {}
}
