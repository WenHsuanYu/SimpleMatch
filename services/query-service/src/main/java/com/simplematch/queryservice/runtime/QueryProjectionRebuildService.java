package com.simplematch.queryservice.runtime;

import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import com.simplematch.queryservice.store.QueryProjectionStore;
import java.util.Objects;
import org.springframework.transaction.support.TransactionTemplate;

/** Explicit operator seam for clearing and rebuilding non-critical query read models. */
public final class QueryProjectionRebuildService {
  private final QueryProjectionStore store;
  private final TransactionTemplate transactionTemplate;

  /** Creates the rebuild operation over the query service's local transaction manager. */
  public QueryProjectionRebuildService(
      QueryProjectionStore store,
      TransactionTemplate transactionTemplate) {
    this.store = Objects.requireNonNull(store, "store");
    this.transactionTemplate = Objects.requireNonNull(transactionTemplate, "transactionTemplate");
  }

  /**
   * Clears reconstructible projections and resets checkpoints without discarding source identity.
   */
  public void resetForReplay() {
    transactionTemplate.executeWithoutResult(ignored -> store.resetForReplay());
  }

  /** Installs a checked final artifact after a replay reset or a trading-day cutover. */
  public void installMarketReference(
      VerifiedMarketReferenceArtifact artifact, long installedAtUnixMs) {
    transactionTemplate.executeWithoutResult(
        ignored -> store.installMarketReference(artifact, installedAtUnixMs));
  }
}
