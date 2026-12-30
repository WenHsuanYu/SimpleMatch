package com.simplematch.tradingquery.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.tradingquery.model.QueryAccountCapacityView;
import com.simplematch.tradingquery.model.QueryAccountSummaryView;
import com.simplematch.tradingquery.model.QueryExecutionHistory;
import com.simplematch.tradingquery.model.QueryExecutionView;
import com.simplematch.tradingquery.model.QueryFreshness;
import com.simplematch.tradingquery.model.QueryOrderView;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Durable PostgreSQL port for query read models and source checkpoints. */
public interface ProjectionStore {
  /** Projects only a record following a Kafka-verified read predecessor. */
  void projectVerifiedMatching(FinalMatchingEventEnvelope envelope,
      ProjectionSource source, ReadPosition readPosition);

  /** Binds Query's durable Matching checkpoint to a single retained Kafka topic instance. */
  Map<Integer, Long> pinAndLoadMatchingPartitions(String topicId, Set<Integer> partitions);

  /**
   * Applies one validated Account lifecycle fact with its exact raw-byte digest.
   *
   * @param event validated lifecycle fact produced by Account
   * @param source exact transport position
   */
  void projectAccountLifecycle(ValidatedAccountLifecycleEvent event, ProjectionSource source);

  /** Records an Account lifecycle gap requiring incident resolution. */
  void markAccountRecoveryRequired(ProjectionSource source);

  /** Reads the durable order projection. */
  Optional<QueryOrderView> findOrder(String orderId);

  /** Reads executions in deterministic event order. */
  List<QueryExecutionView> findExecutions(String orderId);

  /** Reads durable executions by their own account and trading day, without an Order join. */
  List<QueryExecutionView> executionHistory(UUID accountId, QueryExecutionHistory filter);

  /** Reads the latest Account lifecycle summary. */
  Optional<QueryAccountSummaryView> findAccountSummary(String accountId);

  /** Reads the latest Account-owned daily buy capacity for one account and trading day. */
  Optional<QueryAccountCapacityView> findAccountCapacity(UUID accountId, LocalDate day);

  /** Reads durable checkpoint freshness for all consumed sources. */
  QueryFreshness freshness();

}
