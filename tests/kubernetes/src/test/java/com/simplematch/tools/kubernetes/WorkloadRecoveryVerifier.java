package com.simplematch.tools.kubernetes;

import com.simplematch.tools.kubernetes.MatchingRecoveryVerifier.PodIdentity;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.readiness.Readiness;
import java.sql.Connection;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

/**
 * 驗證 Deployment 工作負載（Trade Ledger、QuickFIX Gateway）在 Pod 替換後，
 * 能從 PostgreSQL 持久化狀態無損恢復游標與 session，不重複驗證 K8s Deployment Controller 內部機制.
 */
public final class WorkloadRecoveryVerifier {

  private static final String LEDGER_PROGRESS_SQL =
      """
      SELECT partition_id, last_processed_offset
      FROM persistence.matching_consumer_progress
      WHERE consumer_name = 'persistence-matching-events'
      """;

  private static final String LEDGER_QUARANTINE_COUNT_SQL =
      """
      SELECT COUNT(*)
      FROM persistence.matching_consumer_quarantines
      WHERE status = 'QUARANTINED'
      """;

  private final KubernetesScenarioContext context;

  /** Defines ReplacementMode. */
  public sealed interface ReplacementMode {
    /** Defines GracefulDelete. */
    record GracefulDelete() implements ReplacementMode {}

    /** Defines ImmediateEviction. */
    record ImmediateEviction() implements ReplacementMode {}
  }

  /** Defines LedgerCursorSnapshot. */
  public record LedgerCursorSnapshot(Map<Integer, Long> partitionOffsets, long quarantinedCount) {
    /** Defines LedgerCursorSnapshot. */
    public LedgerCursorSnapshot {
      partitionOffsets = Map.copyOf(Objects.requireNonNull(partitionOffsets, "partitionOffsets"));
    }
  }

  /** Defines RestartResult. */
  public record RestartResult(PodIdentity previous, PodIdentity replacement) {}

  /** Defines WorkloadRecoveryVerifier. */
  public WorkloadRecoveryVerifier(KubernetesScenarioContext context) {
    this.context = Objects.requireNonNull(context, "context");
  }

  /** 替換 Trade Ledger Pod 並驗證持久化 Kafka 游標不倒退且無隔離紀錄. */
  public RestartResult verifyTradeLedgerRestart(
      Connection pg, ReplacementMode mode, Duration budget) {
    final LedgerCursorSnapshot before = readLedgerCursor(pg);
    final RestartResult restart = replaceDeploymentPod("trade-ledger", mode, budget);
    final LedgerCursorSnapshot after = readLedgerCursor(pg);

    if (after.quarantinedCount() != 0) {
      throw new IllegalStateException(
          "Trade Ledger recorded quarantined events after restart: " + after.quarantinedCount());
    }
    for (var entry : before.partitionOffsets().entrySet()) {
      final Long afterOffset = after.partitionOffsets().get(entry.getKey());
      if (afterOffset == null || afterOffset < entry.getValue()) {
        throw new IllegalStateException(
            "Trade Ledger cursor regressed on partition " + entry.getKey()
                + ": before=" + entry.getValue() + ", after=" + afterOffset);
      }
    }
    return restart;
  }

  /** 替換 QuickFIX Gateway Pod 並等待新實例 Ready，供呼叫端重連驗證 PG 持久化 FIX session. */
  public RestartResult replaceGateway(ReplacementMode mode, Duration budget) {
    return replaceDeploymentPod("quickfix-gateway", mode, budget);
  }

  private RestartResult replaceDeploymentPod(
      String appName, ReplacementMode mode, Duration budget) {
    final Pod current = context.requireSingleReadyPod(appName);
    final var previous = new PodIdentity(
        current.getMetadata().getName(), current.getMetadata().getUid());

    final var podResource = context.client().pods()
        .inNamespace(context.namespace())
        .withName(previous.name());
    switch (mode) {
      case ReplacementMode.GracefulDelete() -> podResource.delete();
      case ReplacementMode.ImmediateEviction() -> podResource.withGracePeriod(0L).delete();
    }

    final Pod replacement = context.client().pods()
        .inNamespace(context.namespace())
        .withLabel("app.kubernetes.io/name", appName)
        .waitUntilCondition(
            p -> p != null
                && p.getMetadata() != null
                && !previous.uid().equals(p.getMetadata().getUid())
                && Readiness.isPodReady(p),
            budget.toMillis(),
            TimeUnit.MILLISECONDS);
    if (replacement == null) {
      throw new IllegalStateException("Replacement Pod not found for " + appName);
    }

    return new RestartResult(
        previous, new PodIdentity(replacement.getMetadata().getName(),
            replacement.getMetadata().getUid()));
  }

  private static LedgerCursorSnapshot readLedgerCursor(Connection pg) {
    final JdbcClient db = JdbcClient.create(new SingleConnectionDataSource(pg, true));
    final var offsets = new HashMap<Integer, Long>();
    db.sql(LEDGER_PROGRESS_SQL)
        .query(rs -> {
          offsets.put(rs.getInt("partition_id"), rs.getLong("last_processed_offset"));
        });
    final long quarantined = db.sql(LEDGER_QUARANTINE_COUNT_SQL).query(Long.class).single();
    return new LedgerCursorSnapshot(offsets, quarantined);
  }
}
