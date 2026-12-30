package com.simplematch.riskservice.cdc;

import static com.simplematch.config.delivery.DeliveryMetric.CONNECTOR_LAG_EVENTS;
import static com.simplematch.config.delivery.DeliveryMetric.OBSERVATION_UPDATED_AT_UNIX_MS;
import static com.simplematch.config.delivery.DeliveryMetric.OUTBOX_AGE_MILLIS;

import com.simplematch.config.delivery.DeliveryMetric;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

/** Refreshes admission safety evidence only after Kafka delivery progress is current. */
public final class CdcDeliveryMonitor {
  private static final String COMPONENT = "risk-cdc-delivery";
  private static final Logger LOGGER = LoggerFactory.getLogger(CdcDeliveryMonitor.class);

  private final CdcDeliveryProgressStore store;
  private final CdcDeliveryProgressProbe probe;
  private final MeterRegistry meterRegistry;
  private final CdcDeliveryMonitorContext context;
  private final TransactionTemplate transactions;
  private final Map<DeliveryMetric, AtomicLong> gauges = new EnumMap<>(DeliveryMetric.class);

  private CdcDeliveryMonitor(Builder builder) {
    this.store = builder.store;
    this.probe = builder.probe;
    this.meterRegistry = builder.meterRegistry;
    this.context = builder.context;
    this.transactions = builder.transactions;
  }

  /** Starts a builder with all mandatory CDC delivery monitoring collaborators. */
  public static Builder builder(
      CdcDeliveryProgressStore store,
      CdcDeliveryProgressProbe probe,
      CdcDeliveryMonitorContext context,
      TransactionTemplate transactions) {
    return new Builder(store, probe, context, transactions);
  }

  /** Builder allowing optional diagnostic meter registration over required collaborators. */
  public static final class Builder {
    private final CdcDeliveryProgressStore store;
    private final CdcDeliveryProgressProbe probe;
    private final CdcDeliveryMonitorContext context;
    private final TransactionTemplate transactions;
    private MeterRegistry meterRegistry = new CompositeMeterRegistry();

    private Builder(
        CdcDeliveryProgressStore store,
        CdcDeliveryProgressProbe probe,
        CdcDeliveryMonitorContext context,
        TransactionTemplate transactions) {
      this.store = Objects.requireNonNull(store, "store");
      this.probe = Objects.requireNonNull(probe, "probe");
      this.context = Objects.requireNonNull(context, "context");
      this.transactions = Objects.requireNonNull(transactions, "transactions");
    }

    /** Registers diagnostic lag gauges on the supplied meter registry. */
    public Builder meterRegistry(MeterRegistry registry) {
      this.meterRegistry = Objects.requireNonNull(registry, "meterRegistry");
      return this;
    }

    /** Builds the configured CDC delivery monitor. */
    public CdcDeliveryMonitor build() {
      return new CdcDeliveryMonitor(this);
    }
  }

  /** Refreshes the CDC delivery lag metric when caught up. */
  @Scheduled(fixedDelayString = "${simplematch.risk-service.cdc-delivery.refresh-interval:5s}")
  public void refresh() {
    final boolean caughtUp;
    try {
      caughtUp = probe.isCaughtUp(context.topic());
    } catch (RuntimeException failure) {
      LOGGER.atWarn()
          .addKeyValue("event.action", "cdc-delivery-refresh")
          .addKeyValue("event.outcome", "failure")
          .addKeyValue("kafka.topic", context.topic())
          .setCause(failure)
          .log("The monitor cannot refresh the CDC delivery metric. "
              + "Kafka progress is unavailable.");
      return;
    }
    if (!caughtUp) {
      LOGGER.atWarn()
          .addKeyValue("event.action", "cdc-delivery-refresh")
          .addKeyValue("event.outcome", "deferred")
          .addKeyValue("kafka.topic", context.topic())
          .log("The monitor cannot refresh the CDC delivery metric. "
              + "The observer group is behind Kafka.");
      return;
    }
    final long measuredAtUnixMs = context.clock().millis();
    final CdcDeliverySnapshot snapshot = transactions.execute(
        status -> store.refreshLag(context.metricName(), context.topic(), measuredAtUnixMs));
    observe(CONNECTOR_LAG_EVENTS, snapshot.lagEvents());
    observe(OUTBOX_AGE_MILLIS, snapshot.oldestUndeliveredAgeMillis());
    // Publish the timestamp after the values; separate gauges are not sampled atomically.
    observe(OBSERVATION_UPDATED_AT_UNIX_MS, measuredAtUnixMs);
    LOGGER.atInfo()
        .addKeyValue("event.action", "cdc-delivery-refresh")
        .addKeyValue("event.outcome", "success")
        .addKeyValue("kafka.topic", context.topic())
        .addKeyValue("cdc.lag.events", snapshot.lagEvents())
        .addKeyValue("outbox.oldest.age.ms", snapshot.oldestUndeliveredAgeMillis())
        .log("The monitor refreshed the CDC delivery metric.");
  }

  private void observe(DeliveryMetric metric, long value) {
    gauges.computeIfAbsent(metric, key -> {
      final var holder = new AtomicLong();
      meterRegistry.gauge(
          "simplematch.delivery.observations",
          Tags.of("metric", key.name().toLowerCase(Locale.ROOT), "component", COMPONENT),
          holder);
      return holder;
    }).set(value);
  }
}
