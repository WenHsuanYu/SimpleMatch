package com.simplematch.marketreference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class StableRoutingAllocatorTest {
  private final StableRoutingAllocator allocator = new StableRoutingAllocator();

  @Test
  void createsSameAssignmentsRegardlessOfSourceOrdering() {
    final var ordered = List.of(
        eligible("ROCO", "6488"), eligible("XTAI", "1101"), eligible("XTAI", "2330"));
    final var shuffled = List.of(ordered.get(2), ordered.get(0), ordered.get(1));
    assertThat(allocator.allocate(ordered))
        .isEqualTo(allocator.allocate(shuffled));
    assertThat(allocator.allocate(shuffled).assignments())
        .containsExactly(
            new RoutingAssignment(new InstrumentRef("ROCO", "6488"), 0),
            new RoutingAssignment(new InstrumentRef("XTAI", "1101"), 1),
            new RoutingAssignment(new InstrumentRef("XTAI", "2330"), 2));
  }

  @Test
  void nextDayCanMoveTheSameSymbolToAnotherOwner() {
    final var first = allocator.allocate(List.of(
        eligible("ROCO", "6488"), eligible("XTAI", "2330")));
    final var second = allocator.allocate(List.of(eligible("XTAI", "2330")));
    assertThat(first.assignments())
        .contains(new RoutingAssignment(new InstrumentRef("XTAI", "2330"), 1));
    assertThat(second.assignments())
        .containsExactly(new RoutingAssignment(new InstrumentRef("XTAI", "2330"), 0));
  }

  @ParameterizedTest
  @CsvSource({"5, 2001, 400", "15, 2251, 150"})
  void assignsAllInstrumentsBeyondFormerBookLimits(int count, int total, int load) {
    final var instruments =
        java.util.stream.IntStream.range(0, total)
            .mapToObj(index -> eligible("XTAI", "%04d".formatted(index)))
            .toList();
    final var selected = new StableRoutingAllocator(
        MatchingTopologyProfile.fromPartitionCount(count));
    final var result = selected.allocate(instruments);
    assertThat(result).isEqualTo(selected.allocate(instruments.reversed()));
    assertThat(result.partitionCount()).isEqualTo(count);
    assertThat(result.assignments()).hasSize(total);
    for (int owner = 0; owner < count; owner++) {
      final int partition = owner;
      assertThat(result.assignments()).filteredOn(route -> route.partitionId() == partition)
          .hasSize(owner == 0 ? load + 1 : load);
    }
  }

  @Test
  void rejectsUnsupportedPartitionCountAndDuplicateInstruments() {
    assertThatThrownBy(() -> MatchingTopologyProfile.fromPartitionCount(10))
        .isInstanceOf(MarketReferenceValidationException.class);
    final var instrument = eligible("XTAI", "2330");
    assertThatThrownBy(() -> allocator.allocate(List.of(instrument, instrument)))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("duplicate instruments");
  }

  private ArtifactInstrument eligible(String venueMic, String symbol) {
    return ArtifactInstrument.eligible(
        new InstrumentRef(venueMic, symbol),
        "regular-board-common-stock",
        new ArtifactInstrument.PriceBand(10_000_000L, 9_000_000L, 11_000_000L));
  }
}
