package com.simplematch.queryservice.store;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.queryservice.model.QueryAccountSummaryView;
import com.simplematch.queryservice.model.QueryExecutionView;
import com.simplematch.queryservice.model.QueryFreshness;
import com.simplematch.queryservice.model.QueryMarketReferenceView;
import com.simplematch.queryservice.model.QueryOrderView;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcOperations;

/** JDBC adapter that keeps PostgreSQL durable state ahead of the optional Redis read cache. */
public final class JdbcQueryProjectionStore implements QueryProjectionStore {
  private final JdbcOperations jdbcTemplate;

  /** Creates the query-service JDBC adapter over the service-owned DataSource. */
  public JdbcQueryProjectionStore(JdbcOperations jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
  }

  @Override
  public void projectMatching(
      FinalMatchingEventEnvelope envelope, QueryProjectionSource source) {
    requireMatchingSource(envelope, source);
    final QueryProjectionPosition position = source.position();
    JdbcQueryProjectionState.guardRawMatching(jdbcTemplate, source.topic(), position);
    final String eventId = envelope.eventIdHex();
    final boolean duplicate = !JdbcQueryProjectionState.claimInbox(
        jdbcTemplate, eventId, source.topic(), envelope.payloadSha256(), position);
    if (!duplicate) {
      JdbcQueryMatchingProjection.project(jdbcTemplate, envelope.event(), eventId, position);
    }
    JdbcQueryProjectionState.advanceRawMatching(
        jdbcTemplate, source.topic(), position, eventId, duplicate);
  }

  @Override
  public void projectVerifiedMatching(FinalMatchingEventEnvelope envelope,
      QueryProjectionSource source, ReadPosition readPosition) {
    requireMatchingSource(envelope, source);
    requireVerifiedSource(source, readPosition);
    final QueryProjectionPosition position = source.position();
    final String eventId = envelope.eventIdHex();
    final boolean duplicate = !JdbcQueryProjectionState.claimInbox(
        jdbcTemplate, eventId, source.topic(), envelope.payloadSha256(), position);
    if (!duplicate) {
      JdbcQueryMatchingProjection.project(jdbcTemplate, envelope.event(), eventId, position);
    }
    JdbcQueryProjectionState.advanceVerified(
        jdbcTemplate, source.topic(), position, readPosition, eventId, duplicate);
  }

  private static void requireMatchingSource(
      FinalMatchingEventEnvelope envelope, QueryProjectionSource source) {
    if (!"matching.events".equals(source.topic())
        || source.partition() >= MatchingTopologyProfile.LOCAL_5_400.partitionCount()
        || source.partition() != envelope.event().getPartitionId()) {
      throw new IllegalArgumentException("Invalid Query Matching source topic or partition");
    }
  }

  private static void requireVerifiedSource(
      QueryProjectionSource source, ReadPosition readPosition) {
    Objects.requireNonNull(readPosition, "verified Kafka position");
    if (!"matching.events".equals(source.topic())
        || source.partition() != readPosition.partition()
        || source.offset() != readPosition.offset()) {
      throw new IllegalArgumentException("Query projection source differs from verified read");
    }
  }

  @Override
  public Map<Integer, Long> pinMatching(String topicId, Set<Integer> partitions) {
    return JdbcQueryProjectionState.pinMatching(jdbcTemplate, topicId, partitions);
  }

  @Override
  public void projectAccountLifecycle(
      AccountLifecycleEvent event,
      byte[] rawPayload,
      QueryProjectionSource source) {
    final String eventId = event.getMetadata().getEventId();
    if (!UUID.fromString(eventId).toString().equals(eventId)) {
      throw new IllegalArgumentException(
          "Account lifecycle event_id must be a canonical lowercase UUID");
    }
    final QueryProjectionPosition position = source.position();
    if (!JdbcQueryProjectionState.claimInbox(
        jdbcTemplate,
        eventId,
        source.topic(),
        FinalMatchingEventEnvelope.sha256(rawPayload),
        position)) {
      JdbcQueryProjectionState.consumeAccountDuplicate(jdbcTemplate, source.topic(), position);
      return;
    }
    JdbcQueryProjectionState.assertContiguous(jdbcTemplate, source.topic(), position);
    JdbcQueryAccountProjection.project(jdbcTemplate, event, eventId, position);
    JdbcQueryProjectionState.advance(jdbcTemplate, source.topic(), position);
  }

  @Override
  public void installMarketReference(
      VerifiedMarketReferenceArtifact artifact, long installedAtUnixMs) {
    JdbcQueryMarketReferenceProjection.install(jdbcTemplate, artifact, installedAtUnixMs);
  }

  @Override
  public void markRecoveryRequired(QueryProjectionSource source) {
    if ("matching.events".equals(source.topic())
        && source.partition() >= MatchingTopologyProfile.LOCAL_5_400.partitionCount()) {
      throw new IllegalArgumentException("Invalid Query Matching source partition");
    }
    JdbcQueryProjectionState.markRecoveryRequired(
        jdbcTemplate, source.topic(), source.position());
  }

  @Override
  public void markVerifiedRecoveryRequired(
      QueryProjectionSource source, ReadPosition readPosition) {
    requireVerifiedSource(source, readPosition);
    JdbcQueryProjectionState.markVerifiedRecoveryRequired(
        jdbcTemplate, source.topic(), source.position(), readPosition);
  }

  @Override
  public Optional<QueryOrderView> findOrder(String orderId) {
    return JdbcQueryProjectionReads.findOrder(jdbcTemplate, orderId);
  }

  @Override
  public List<QueryExecutionView> findExecutions(String orderId) {
    return JdbcQueryProjectionReads.findExecutions(jdbcTemplate, orderId);
  }

  @Override
  public Optional<QueryAccountSummaryView> findAccountSummary(String accountId) {
    return JdbcQueryProjectionReads.findAccountSummary(jdbcTemplate, accountId);
  }

  @Override
  public Optional<QueryMarketReferenceView> findMarketReference(
      String tradingDay, String venueMic, String symbol) {
    return JdbcQueryProjectionReads.findMarketReference(
        jdbcTemplate, tradingDay, venueMic, symbol);
  }

  @Override
  public QueryFreshness freshness() {
    return JdbcQueryProjectionReads.freshness(jdbcTemplate);
  }

  @Override
  public void resetForReplay() {
    JdbcQueryProjectionState.resetForReplay(jdbcTemplate);
  }
}
