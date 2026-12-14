package com.simplematch.accountservice.matching;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatusProvider;
import java.util.Map;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

/** Exposes Account final-event readiness without degrading merely because no trades occur. */
public final class AccountFinalMatchingEventsHealthIndicator implements HealthIndicator {
  private final AccountFinalMatchingEventStatus status;
  private final CriticalConsumerOperationalStatusProvider provider;
  private final boolean enabled;

  /** Creates the Account final-event health indicator. */
  public AccountFinalMatchingEventsHealthIndicator(AccountFinalMatchingEventStatus status,
      CriticalConsumerOperationalStatusProvider provider, boolean enabled) {
    this.status = status;
    this.provider = provider;
    this.enabled = enabled;
  }

  @Override
  public Health health() {
    if (!enabled) {
      return Health.up().withDetail("state", "DISABLED")
          .withDetail("committedOffsets", Map.of())
          .withDetail("oldestUnprocessedAgeMillis", Map.of()).build();
    }
    final var observed = provider.current(status::oldestUnprocessedAgeMillis);
    final String state = observed.quarantined() ? "QUARANTINED"
        : observed.sourceTopicId() == null ? "SOURCE_UNVERIFIED" : "READY";
    final var builder = "READY".equals(state) ? Health.up() : Health.outOfService();
    builder
        .withDetail("state", state)
        .withDetail("committedOffsets", observed.committedOffsets())
        .withDetail("oldestUnprocessedAgeMillis", observed.oldestUnprocessedAgeMillis());
    status.quarantinePosition().filter(ignored -> observed.quarantined())
        .ifPresent(position -> builder.withDetail("quarantinePosition", position));
    return builder.build();
  }
}
