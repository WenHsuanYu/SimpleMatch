package com.simplematch.tools.kubernetes;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * 深模組：驗證 Matching StatefulSet Pod 在 K8s 原生替換後，
 * 能維持 Kafka offset 不倒退並接續處理既有 resting order 的 FIX 撤單.
 *
 * <p>重複投遞冪等性與細粒度帳務公式已下放至各服務元件測試，不在此層重複驗證.
 */
public final class MatchingRecoveryVerifier {

  private final MatchingCluster cluster;
  private final OrderCancelClient cancelClient;
  private final OrderStateReader stateReader;

  /** Defines MatchingRecoveryVerifier. */
  public MatchingRecoveryVerifier(
      MatchingCluster cluster,
      OrderCancelClient cancelClient,
      OrderStateReader stateReader) {
    this.cluster = Objects.requireNonNull(cluster, "cluster");
    this.cancelClient = Objects.requireNonNull(cancelClient, "cancelClient");
    this.stateReader = Objects.requireNonNull(stateReader, "stateReader");
  }

  /** 要在 K8s 層驗證的最小訂單事實（不可變值物件）. */
  public record RestingOrder(
      UUID orderId,
      String clOrdId,
      int partition,
      long sourceInputOffset,
      long committedOffsetBeforeFault) {
    /** Defines RestingOrder. */
    public RestingOrder {
      Objects.requireNonNull(orderId, "orderId");
      if (clOrdId == null || clOrdId.isBlank()) {
        throw new IllegalArgumentException("clOrdId must not be blank");
      }
      if (partition < 0) {
        throw new IllegalArgumentException("partition must be non-negative");
      }
      if (sourceInputOffset < 0) {
        throw new IllegalArgumentException("sourceInputOffset must be non-negative");
      }
      if (committedOffsetBeforeFault < sourceInputOffset + 1) {
        throw new IllegalArgumentException(
            "committedOffsetBeforeFault must include sourceInputOffset");
      }
    }
  }

  /** K8s 層只關注具代表性的故障注入策略，避免在同一個測試裡疊跑多套重複復原流程. */
  public sealed interface FaultMode {
    /** 透過 K8s 原生 delete pod 觸發 StatefulSet 重建（優雅替換）. */
    record PodReplacement() implements FaultMode {}

    /** 強制立即刪除（gracePeriodSeconds=0），模擬非優雅中斷重建. */
    record ImmediatePodEviction() implements FaultMode {}
  }

  /** 封閉的驗證結果，讓呼叫端以 exhaustive switch 處理，不靠鬆散的 JsonNode 欄位. */
  public sealed interface RecoveryOutcome {
    /** Defines Verified. */
    record Verified(
        String previousPodUid,
        String replacementPodUid,
        long committedOffsetAfterFault,
        String cancelExecId) implements RecoveryOutcome {}

    /** Defines OffsetRegressed. */
    record OffsetRegressed(long before, long after) implements RecoveryOutcome {}

    /** Defines CancelMismatch. */
    record CancelMismatch(String expectedExecId,
        String observedExecId) implements RecoveryOutcome {}
  }

  /** Defines PodIdentity. */
  public record PodIdentity(String name, String uid) {
    /** Defines PodIdentity. */
    public PodIdentity {
      if (name == null || name.isBlank()) {
        throw new IllegalArgumentException("pod name must not be blank");
      }
      if (uid == null || uid.isBlank()) {
        throw new IllegalArgumentException("pod uid must not be blank");
      }
    }
  }

  /** Defines CancelReceipt. */
  public record CancelReceipt(String execId) {
    /** Defines CancelReceipt. */
    public CancelReceipt {
      if (execId == null || execId.isBlank()) {
        throw new IllegalArgumentException("execId must not be blank");
      }
    }
  }

  /** Defines CancelledOrderView. */
  public record CancelledOrderView(
      UUID orderId, String execId, boolean persistenceCancelled, boolean reservationReleased) {
    /** Defines CancelledOrderView. */
    public CancelledOrderView {
      Objects.requireNonNull(orderId, "orderId");
      if (execId == null || execId.isBlank()) {
        throw new IllegalArgumentException("execId must not be blank");
      }
    }

    /** Defines isFullySettled. */
    public boolean isFullySettled() {
      return persistenceCancelled && reservationReleased;
    }
  }

  // --- 極薄且最小權限的外部邊界介面 ---

  /** Defines MatchingCluster. */
  public interface MatchingCluster {
    /** Returns the current owner pod for the given partition. */
    PodIdentity currentOwner(int partition) throws Exception;

    /**
     * 刪除舊 Pod 並透過 K8s Watch API 等待新 UID 的 Pod 通過 readinessProbe（含 replay 完成）.
     */
    PodIdentity replaceAndAwaitReady(PodIdentity previous, FaultMode mode, Duration budget)
        throws Exception;

    /** 透過標準 Kafka AdminClient 查詢 committed offset，不需起 Observer Pod. */
    long committedNextOffset(int partition, Duration budget) throws Exception;
  }

  /** Defines OrderCancelClient. */
  @FunctionalInterface
  public interface OrderCancelClient {
    /** Submits a cancel request for the resting order. */
    CancelReceipt cancel(String clOrdId, Duration budget) throws Exception;
  }

  /** Defines OrderStateReader. */
  @FunctionalInterface
  public interface OrderStateReader {
    /** Waits until the order reaches a durable cancelled view. */
    CancelledOrderView awaitCancelled(UUID orderId, Duration budget) throws Exception;
  }

  // --- 核心流程：線性、清晰、零 CLI 細節 ---

  /** Defines verify. */
  public RecoveryOutcome verify(RestingOrder order, FaultMode mode, Duration totalBudget)
      throws Exception {
    Objects.requireNonNull(order, "order");
    Objects.requireNonNull(mode, "mode");
    final Instant deadline = Instant.now().plus(Objects.requireNonNull(totalBudget, "totalBudget"));

    final PodIdentity previous = cluster.currentOwner(order.partition());
    final PodIdentity replacement =
        cluster.replaceAndAwaitReady(previous, mode, remainingBudget(deadline));

    if (previous.uid().equals(replacement.uid())) {
      throw new IllegalStateException("Pod UID did not change after fault injection: " + previous);
    }

    final long committedAfter =
        cluster.committedNextOffset(order.partition(), remainingBudget(deadline));
    if (committedAfter < order.committedOffsetBeforeFault()) {
      return new RecoveryOutcome.OffsetRegressed(order.committedOffsetBeforeFault(),
          committedAfter);
    }

    final CancelReceipt wireReceipt =
        cancelClient.cancel(order.clOrdId(), remainingBudget(deadline));
    final CancelledOrderView durable =
        stateReader.awaitCancelled(order.orderId(), remainingBudget(deadline));

    if (!wireReceipt.execId().equals(durable.execId())) {
      return new RecoveryOutcome.CancelMismatch(wireReceipt.execId(), durable.execId());
    }
    if (!durable.isFullySettled()) {
      throw new IllegalStateException("Order cancellation did not settle across owners: "
          + durable);
    }

    return new RecoveryOutcome.Verified(
        previous.uid(), replacement.uid(), committedAfter, wireReceipt.execId());
  }

  private static Duration remainingBudget(Instant deadline) {
    final Duration remaining = Duration.between(Instant.now(), deadline);
    if (remaining.isNegative() || remaining.isZero()) {
      throw new IllegalStateException("Recovery verification budget exhausted");
    }
    return remaining;
  }
}
