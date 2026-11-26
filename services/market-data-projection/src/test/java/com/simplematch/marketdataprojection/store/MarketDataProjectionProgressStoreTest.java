package com.simplematch.marketdataprojection.store;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.simplematch.marketdataprojection.runtime.MarketDataProjectionGapException;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

/** Checks that unproven Kafka offset gaps cannot silently advance projection progress. */
class MarketDataProjectionProgressStoreTest {
  private final JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
  private final MarketDataProjectionProgressStore store =
      new MarketDataProjectionProgressStore(jdbcTemplate);

  @Test
  void rejectsUnprovenPhysicalOffsetGapForNewEvent() {
    givenProgress(10L, "READY");

    assertThatThrownBy(() -> store.assertContiguous(new MarketDataProjectionPosition(0, 12L, 100L)))
        .isInstanceOf(MarketDataProjectionGapException.class);
  }

  @Test
  void knownDuplicateCannotSkipAnUnprovenPhysicalOffsetGap() {
    givenProgress(10L, "READY");

    assertThatThrownBy(() -> store.acceptDuplicate(new MarketDataProjectionPosition(0, 12L, 100L)))
        .isInstanceOf(MarketDataProjectionGapException.class);
    verify(jdbcTemplate, never()).update(anyString(), eq(0), eq(12L), eq("READY"), eq(100L));
  }

  @Test
  void knownDuplicateAtNextOffsetAdvancesCheckpointWithoutNewBusinessMutation() {
    givenProgress(10L, "READY");

    assertThatCode(() -> store.acceptDuplicate(new MarketDataProjectionPosition(0, 11L, 100L)))
        .doesNotThrowAnyException();
    verify(jdbcTemplate).update(anyString(), eq(0), eq(11L), eq("READY"), eq(100L));
  }

  @Test
  void olderKnownDuplicateDoesNotRegressCheckpoint() {
    givenProgress(12L, "READY");

    assertThatCode(() -> store.acceptDuplicate(new MarketDataProjectionPosition(0, 10L, 100L)))
        .doesNotThrowAnyException();
    verify(jdbcTemplate).query(
        anyString(),
        org.mockito.ArgumentMatchers.<RowMapper<MarketDataProjectionProgress>>any(),
        eq(0));
    verify(jdbcTemplate, never()).update(anyString(), eq(0), eq(10L), eq("READY"), eq(100L));
  }

  @Test
  void rejectsNewEventAtSameOrEarlierOffset() {
    givenProgress(12L, "READY");

    assertThatThrownBy(() -> store.assertContiguous(new MarketDataProjectionPosition(0, 11L, 100L)))
        .isInstanceOf(MarketDataProjectionGapException.class);
    assertThatThrownBy(() -> store.assertContiguous(new MarketDataProjectionPosition(0, 12L, 100L)))
        .isInstanceOf(MarketDataProjectionGapException.class);
  }

  @Test
  void refusesAllProgressAfterResyncIsRequired() {
    givenProgress(12L, "RESYNC_REQUIRED");

    assertThatThrownBy(() -> store.assertContiguous(new MarketDataProjectionPosition(0, 15L, 100L)))
        .isInstanceOf(MarketDataProjectionGapException.class);
    assertThatThrownBy(() -> store.acceptDuplicate(new MarketDataProjectionPosition(0, 11L, 100L)))
        .isInstanceOf(MarketDataProjectionGapException.class);
  }

  private void givenProgress(long offset, String recoveryState) {
    when(jdbcTemplate.query(
            anyString(),
            org.mockito.ArgumentMatchers.<RowMapper<MarketDataProjectionProgress>>any(),
            eq(0)))
        .thenReturn(List.of(new MarketDataProjectionProgress(offset, recoveryState)));
  }
}
