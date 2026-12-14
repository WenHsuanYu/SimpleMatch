package com.simplematch.queryservice.runtime;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.account.v2.AccountLifecycleEvent;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.queryservice.store.QueryProjectionSource;
import com.simplematch.queryservice.store.QueryProjectionStore;
import java.util.Map;
import java.util.Set;
import org.springframework.transaction.annotation.Transactional;

/** Owns one atomic PostgreSQL projection outcome for each asynchronous source fact. */
public class QueryProjectionApplicationService {
  private static final int TRANSACTION_TIMEOUT_SECONDS = 8;
  private final QueryProjectionStore store;

  /** Creates the application service over the durable query projection port. */
  public QueryProjectionApplicationService(QueryProjectionStore store) {
    this.store = store;
  }

  /** Pins the entire Matching topic and reads its assigned checkpoints in one transaction. */
  @Transactional(timeout = TRANSACTION_TIMEOUT_SECONDS)
  public Map<Integer, Long> pinMatching(String topicId, Set<Integer> partitions) {
    return store.pinMatching(topicId, partitions);
  }

  /** Projects one final Matching Event, inbox claim, model update, and checkpoint atomically. */
  @Transactional(timeout = TRANSACTION_TIMEOUT_SECONDS)
  public void projectMatching(
      FinalMatchingEventEnvelope envelope, QueryProjectionSource source) {
    store.projectMatching(envelope, source);
  }

  /** Persists ordered, verified Matching facts under the existing PG transaction boundary. */
  @Transactional(timeout = TRANSACTION_TIMEOUT_SECONDS)
  public void projectVerifiedMatching(FinalMatchingEventEnvelope envelope,
      QueryProjectionSource source, ReadPosition readPosition) {
    store.projectVerifiedMatching(envelope, source, readPosition);
  }

  /** Projects one Account lifecycle fact, model update, and checkpoint atomically. */
  @Transactional(timeout = TRANSACTION_TIMEOUT_SECONDS)
  public void projectAccountLifecycle(
      AccountLifecycleEvent event,
      byte[] rawPayload,
      QueryProjectionSource source) {
    store.projectAccountLifecycle(event, rawPayload, source);
  }

  /** Installs a verified immutable market-reference artifact in one local transaction. */
  @Transactional(timeout = TRANSACTION_TIMEOUT_SECONDS)
  public void installMarketReference(
      VerifiedMarketReferenceArtifact artifact, long installedAtUnixMs) {
    store.installMarketReference(artifact, installedAtUnixMs);
  }
}
