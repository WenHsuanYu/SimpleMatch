package com.simplematch.marketdataprojection.unified.rebuild;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.simplematch.marketdataprojection.store.JdbcUnifiedMarketDataProjectionStore;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionOperations;

class UnifiedMarketDataRebuildServiceTest {
  private final UnifiedMarketDataRebuildQuiescence quiescence =
      mock(UnifiedMarketDataRebuildQuiescence.class);
  private final UnifiedMarketDataRebuildSourceProof sourceProof =
      mock(UnifiedMarketDataRebuildSourceProof.class);
  private final JdbcUnifiedMarketDataProjectionStore store =
      mock(JdbcUnifiedMarketDataProjectionStore.class);
  private final TransactionStatus transactionStatus = mock(TransactionStatus.class);
  private final TransactionOperations transaction = new TransactionOperations() {
    @Override
    public <T> T execute(TransactionCallback<T> callback) {
      return callback.doInTransaction(transactionStatus);
    }
  };

  @Test
  void sourceRetentionFailureCannotClearAnyStateAndCannotRetryOnSamePod() {
    doThrow(new IllegalStateException("matching.events partition 2 lost offset 0"))
        .when(sourceProof).verifyAndReplay(any(), any());
    final UnifiedMarketDataRebuildService service = service();

    assertThatThrownBy(service::rebuild)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("offset 0");
    assertThatThrownBy(service::rebuild)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Recreate this Local Pod");
    verify(quiescence).quiesce();
    verify(sourceProof).verifyAndReplay(any(), any());
    // One transient reset is rolled back by the transaction; no durable second reset occurs.
    verify(store, times(1)).resetForVerifiedRebuild(123_456L);
  }

  @Test
  void successfulRebuildStopsOldGenerationAndRotatesOnceInsideTransaction() {
    final UnifiedMarketDataRebuildService service = service();

    final var response = service.rebuild();
    assertThat(response.status()).isEqualTo("RESTART_REQUIRED");
    assertThat(response.nextStep()).contains("did not change Kafka consumer group offsets")
        .contains("cleared PostgreSQL projection data and source progress");
    final InOrder order = inOrder(quiescence, sourceProof, store);
    order.verify(quiescence).quiesce();
    order.verify(store).resetForVerifiedRebuild(123_456L);
    order.verify(sourceProof).verifyAndReplay(any(), any());
    order.verify(store).resetForVerifiedRebuild(123_456L);
    assertThatThrownBy(service::rebuild).hasMessageContaining("Recreate this Local Pod");
    verify(store, times(2)).resetForVerifiedRebuild(123_456L);
    verify(transactionStatus).setRollbackOnly();
  }

  @Test
  void failedQuiescenceLeavesDurableGenerationUnchanged() {
    doThrow(new IllegalStateException("listener refused to stop"))
        .when(quiescence).quiesce();

    assertThatThrownBy(service()::rebuild)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("listener refused");
    verifyNoInteractions(sourceProof, store);
  }

  private UnifiedMarketDataRebuildService service() {
    return new UnifiedMarketDataRebuildService(
        quiescence, sourceProof, store, transaction,
        Clock.fixed(Instant.ofEpochMilli(123_456L), ZoneOffset.UTC));
  }
}
