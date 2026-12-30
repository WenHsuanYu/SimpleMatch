package com.simplematch.tradingquery.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.tradingquery.model.QueryAccountCapacityView;
import com.simplematch.tradingquery.model.QueryAccountSummaryView;
import com.simplematch.tradingquery.model.QueryExecutionHistory;
import com.simplematch.tradingquery.model.QueryExecutionView;
import com.simplematch.tradingquery.model.QueryFreshness;
import com.simplematch.tradingquery.model.QueryOrderView;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcOperations;

/** JDBC adapter for durable Query projections. */
public final class JdbcProjectionStore implements ProjectionStore {
  private final JdbcOperations jdbcTemplate;
  private final JdbcProjectionState state;
  private final MatchingTopologyProfile topologyProfile;

  /** Creates the trading-query JDBC adapter over the service-owned DataSource. */
  public JdbcProjectionStore(
      JdbcOperations jdbcTemplate, MatchingTopologyProfile topologyProfile) {
    this.jdbcTemplate = jdbcTemplate;
    this.state = new JdbcProjectionState(jdbcTemplate);
    this.topologyProfile = Objects.requireNonNull(topologyProfile, "Matching topology");
  }

  @Override
  public void projectVerifiedMatching(FinalMatchingEventEnvelope envelope,
      ProjectionSource source, ReadPosition readPosition) {
    requireMatchingSource(envelope, source);
    requireVerifiedSource(source, readPosition);
    final String eventId = envelope.eventIdHex();
    final boolean duplicate = !state.claimInbox(eventId, envelope.payloadSha256(), source);
    if (!duplicate) {
      JdbcMatchingProjection.project(jdbcTemplate, envelope.event(), eventId, source.position());
    }
    state.advanceVerified(source, readPosition, eventId, duplicate);
  }

  private void requireMatchingSource(
      FinalMatchingEventEnvelope envelope, ProjectionSource source) {
    if (!"matching.events".equals(source.topic())
        || source.partition() >= topologyProfile.partitionCount()
        || source.partition() != envelope.event().getPartitionId()) {
      throw new IllegalArgumentException("Invalid Query Matching source topic or partition");
    }
  }

  private static void requireVerifiedSource(
      ProjectionSource source, ReadPosition readPosition) {
    Objects.requireNonNull(readPosition, "verified Kafka position");
    if (source.partition() != readPosition.partition()
        || source.offset() != readPosition.offset()) {
      throw new IllegalArgumentException("Query projection source differs from verified read");
    }
  }

  @Override
  public Map<Integer, Long> pinAndLoadMatchingPartitions(String topicId, Set<Integer> partitions) {
    return state.pinAndLoadMatchingPartitions(
        topicId, partitions, topologyProfile.partitionCount());
  }

  @Override
  public void projectAccountLifecycle(
      ValidatedAccountLifecycleEvent validated, ProjectionSource source) {
    requireAccountSource(source);
    if (!state.claimInbox(validated.eventId().toString(), validated.payloadSha256(), source)) {
      state.consumeAccountDuplicate(source);
      return;
    }
    state.assertContiguous(source);
    if (validated.isCapacity()) {
      JdbcAccountCapacityProjection.project(jdbcTemplate, validated, source);
    } else {
      JdbcAccountProjection.project(jdbcTemplate, validated, source.position());
    }
    state.advance(source);
  }

  @Override
  public void markAccountRecoveryRequired(ProjectionSource source) {
    requireAccountSource(source);
    state.markAccountRecoveryRequired(source);
  }

  private static void requireAccountSource(ProjectionSource source) {
    if ("matching.events".equals(source.topic())) {
      throw new IllegalArgumentException("Matching source requires verified read authority");
    }
  }

  @Override
  public Optional<QueryOrderView> findOrder(String orderId) {
    return JdbcProjectionReads.findOrder(jdbcTemplate, orderId);
  }

  @Override
  public List<QueryExecutionView> findExecutions(String orderId) {
    return JdbcProjectionReads.findExecutions(jdbcTemplate, orderId);
  }

  @Override
  public List<QueryExecutionView> executionHistory(UUID accountId, QueryExecutionHistory filter) {
    return JdbcProjectionReads.executionHistory(jdbcTemplate, accountId, filter);
  }

  @Override
  public Optional<QueryAccountSummaryView> findAccountSummary(String accountId) {
    return JdbcProjectionReads.findAccountSummary(jdbcTemplate, accountId);
  }

  @Override
  public Optional<QueryAccountCapacityView> findAccountCapacity(UUID accountId, LocalDate day) {
    return JdbcProjectionReads.findAccountCapacity(jdbcTemplate, accountId, day);
  }

  @Override
  public QueryFreshness freshness() {
    return JdbcProjectionReads.freshness(jdbcTemplate);
  }

}
