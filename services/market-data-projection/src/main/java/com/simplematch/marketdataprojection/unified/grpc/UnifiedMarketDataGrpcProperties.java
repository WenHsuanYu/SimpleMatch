package com.simplematch.marketdataprojection.unified.grpc;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Bounded public gRPC settings for the Local Unified Market Data service. */
@ConfigurationProperties("simplematch.market-data-projection.unified.grpc")
public record UnifiedMarketDataGrpcProperties(
    Integer port, Integer subscriberQueueCapacity, Integer maximumSubscribers) {
  private static final int DEFAULT_PORT = 50053;
  private static final int DEFAULT_QUEUE_CAPACITY = 256;
  private static final int DEFAULT_MAXIMUM_SUBSCRIBERS = 256;
  // The broadcaster uses one platform thread per subscriber. This guard is independent of
  // queue slots and avoids allocating hundreds of thousands of threads with queue size one.
  private static final int MAXIMUM_SUBSCRIBERS = 512;
  // A ceiling on preallocated per-subscriber queue references, not a JVM memory-limit estimate.
  // Local defaults use 65,536 slots. Loaded RSS/cgroup calibration remains separate (#267).
  private static final long MAX_QUEUED_REFERENCE_SLOTS = 262_144L;

  /** Normalizes missing Local values and rejects unbounded subscriber resources. */
  public UnifiedMarketDataGrpcProperties {
    port = port == null ? Integer.valueOf(DEFAULT_PORT) : port;
    subscriberQueueCapacity =
        subscriberQueueCapacity == null
            ? Integer.valueOf(DEFAULT_QUEUE_CAPACITY) : subscriberQueueCapacity;
    maximumSubscribers =
        maximumSubscribers == null
            ? Integer.valueOf(DEFAULT_MAXIMUM_SUBSCRIBERS) : maximumSubscribers;
    if (port < 0 || port > 65_535) {
      throw new IllegalArgumentException("Unified Market Data gRPC port is invalid");
    }
    if (subscriberQueueCapacity <= 0 || maximumSubscribers <= 0) {
      throw new IllegalArgumentException("Unified Market Data subscriber limits must be positive");
    }
    if (maximumSubscribers > MAXIMUM_SUBSCRIBERS) {
      throw new IllegalArgumentException(
          "Unified Market Data allows at most " + MAXIMUM_SUBSCRIBERS + " concurrent subscribers");
    }
    if ((long) subscriberQueueCapacity * maximumSubscribers > MAX_QUEUED_REFERENCE_SLOTS) {
      throw new IllegalArgumentException(
          "Maximum subscribers multiplied by queue capacity exceeds "
              + MAX_QUEUED_REFERENCE_SLOTS + " total entries");
    }
  }
}
