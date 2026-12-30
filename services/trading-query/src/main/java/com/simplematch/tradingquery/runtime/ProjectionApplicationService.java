package com.simplematch.tradingquery.runtime;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;
import com.simplematch.tradingquery.store.ProjectionSource;
import com.simplematch.tradingquery.store.ProjectionStore;
import com.simplematch.tradingquery.store.ValidatedAccountLifecycleEvent;
import java.util.Map;
import java.util.Set;
import org.springframework.transaction.annotation.Transactional;

/** Owns one atomic PostgreSQL projection outcome for each asynchronous source fact. */
@Transactional
public class ProjectionApplicationService {
  private final ProjectionStore store;

  /** Creates the application service over the durable query projection port. */
  public ProjectionApplicationService(ProjectionStore store) {
    this.store = store;
  }

  /** Pins the entire Matching topic and reads its assigned checkpoints in one transaction. */
  public Map<Integer, Long> pinAndLoadMatchingPartitions(String topicId, Set<Integer> partitions) {
    return store.pinAndLoadMatchingPartitions(topicId, partitions);
  }

  /** Persists ordered, verified Matching facts under the existing PG transaction boundary. */
  public void projectVerifiedMatching(FinalMatchingEventEnvelope envelope,
      ProjectionSource source, ReadPosition readPosition) {
    store.projectVerifiedMatching(envelope, source, readPosition);
  }

  /** Projects one validated Account lifecycle fact, model update, and checkpoint atomically. */
  public void projectAccountLifecycle(
      ValidatedAccountLifecycleEvent event, ProjectionSource source) {
    store.projectAccountLifecycle(event, source);
  }
}
