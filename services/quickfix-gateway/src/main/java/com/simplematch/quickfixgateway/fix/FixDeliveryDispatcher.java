package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Sends durable FIX report intents at least once while keeping per-order ordering serial.
 *
 * <p>A blocked or failing order is isolated with independent exponential backoff so healthy orders
 * continue dispatching without head-of-line stalls.
 */
public final class FixDeliveryDispatcher {
  private static final Logger LOGGER = LoggerFactory.getLogger(FixDeliveryDispatcher.class);
  private static final Duration INITIAL_BACKOFF = Duration.ofSeconds(1);
  private static final Duration MAX_BACKOFF = Duration.ofSeconds(30);
  private static final int ALERT_ATTEMPT_THRESHOLD = 3;
  private static final int DEFAULT_MAXIMUM_BATCH_SIZE = 100;

  private final JdbcFixDeliveryStore store;
  private final DeliveryExecutionReportMapper reportMapper = new DeliveryExecutionReportMapper();
  private final FixSessionMessageSender sender;
  private final OrderSessionRegistry orderSessionRegistry;
  private final Clock clock;
  private final int maximumBatchSize;
  private final Map<String, BlockedOrder> blockedOrders = new HashMap<>();

  private FixDeliveryDispatcher(Builder builder) {
    if (builder.maximumBatchSize <= 0) {
      throw new IllegalArgumentException("maximumBatchSize must be positive");
    }
    this.store = builder.store;
    this.sender = builder.sender;
    this.orderSessionRegistry = builder.orderSessionRegistry;
    this.clock = builder.clock;
    this.maximumBatchSize = builder.maximumBatchSize;
  }

  /** Starts a builder with the required durable store, sender, and session registry. */
  public static Builder builder(
      JdbcFixDeliveryStore store,
      FixSessionMessageSender sender,
      OrderSessionRegistry orderSessionRegistry) {
    return new Builder(store, sender, orderSessionRegistry);
  }

  /** Configures optional clock and batch-size tuning for {@link FixDeliveryDispatcher}. */
  public static final class Builder {
    private final JdbcFixDeliveryStore store;
    private final FixSessionMessageSender sender;
    private final OrderSessionRegistry orderSessionRegistry;
    private Clock clock = Clock.systemUTC();
    private int maximumBatchSize = DEFAULT_MAXIMUM_BATCH_SIZE;

    private Builder(
        JdbcFixDeliveryStore store,
        FixSessionMessageSender sender,
        OrderSessionRegistry orderSessionRegistry) {
      this.store = Objects.requireNonNull(store, "store");
      this.sender = Objects.requireNonNull(sender, "sender");
      this.orderSessionRegistry =
          Objects.requireNonNull(orderSessionRegistry, "orderSessionRegistry");
    }

    /** Sets the clock used for backoff scheduling and sent timestamps. */
    public Builder clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock");
      return this;
    }

    /** Sets the positive per-sweep durable batch limit. */
    public Builder maximumBatchSize(int maximumBatchSize) {
      this.maximumBatchSize = maximumBatchSize;
      return this;
    }

    /** Creates the validated FIX delivery dispatcher. */
    public FixDeliveryDispatcher build() {
      return new FixDeliveryDispatcher(this);
    }
  }

  /**
   * Retries a bounded ordered batch; a failing order backs off independently without blocking
   * reports for other orders.
   */
  @Scheduled(
      fixedDelayString =
          "${simplematch.quickfix-gateway.final-matching-events.delivery.retry-delay-millis:1000}")
  public synchronized void dispatchPendingIntents() {
    final Instant now = clock.instant();
    final Set<String> blockedInSweep = new HashSet<>();
    for (FixDeliveryIntent intent : store.findPending(maximumBatchSize)) {
      final String orderId = intent.recipient().orderId().toString();
      if (blockedInSweep.contains(orderId)) {
        continue;
      }
      if (orderSessionRegistry.initialResponseInFlight(orderId)) {
        // Do not wait on the ingress thread, which may hold the QuickFIX session lock.
        // Skip only this order so later reports for the same order stay strictly ordered.
        blockedInSweep.add(orderId);
        continue;
      }
      final BlockedOrder blocked = blockedOrders.get(orderId);
      if (blocked != null && now.isBefore(blocked.nextRetryAt())) {
        blockedInSweep.add(orderId);
        continue;
      }
      try {
        sender.send(intent.recipient().sessionId(), reportMapper.render(intent));
        if (store.markSent(
            intent.identity().eventId(), intent.recipient().orderId(), clock.millis())) {
          blockedOrders.remove(orderId);
          orderSessionRegistry.recordFinalOrderStatus(orderId, intent.report().orderStatus());
        }
      } catch (RuntimeException failure) {
        final int attempts = blocked == null ? 1 : blocked.attempts() + 1;
        final Duration backoff = backoffFor(attempts);
        final Instant nextRetryAt = now.plus(backoff);
        blockedOrders.put(orderId, new BlockedOrder(attempts, nextRetryAt));
        blockedInSweep.add(orderId);
        if (attempts >= ALERT_ATTEMPT_THRESHOLD) {
          if (LOGGER.isErrorEnabled()) {
            LOGGER.error(
                "FIX delivery repeatedly failing event_id={} order_id={} "
                    + "attempts={} next_retry_at={}",
                intent.identity().eventId(),
                intent.recipient().orderId(),
                attempts,
                nextRetryAt,
                failure);
          }
        } else if (LOGGER.isWarnEnabled()) {
          LOGGER.warn(
              "FIX delivery remains pending event_id={} order_id={} "
                  + "attempts={} next_retry_at={}",
              intent.identity().eventId(),
              intent.recipient().orderId(),
              attempts,
              nextRetryAt,
              failure);
        }
      }
    }
  }

  private static Duration backoffFor(int attempts) {
    final int shift = Math.min(Math.max(0, attempts - 1), 5);
    final Duration scaled = INITIAL_BACKOFF.multipliedBy(1L << shift);
    return scaled.compareTo(MAX_BACKOFF) > 0 ? MAX_BACKOFF : scaled;
  }

  private record BlockedOrder(int attempts, Instant nextRetryAt) {}
}
