package com.simplematch.marketreference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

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

  @Test
  void neverExceedsFiveOwnersOrFourHundredBooksPerOwner() {
    final var instruments =
        java.util.stream.IntStream.range(0, 2_000)
            .mapToObj(index -> eligible("XTAI", "%04d".formatted(index)))
            .toList();
    final var result = allocator.allocate(instruments);
    assertThat(result.partitionCount()).isEqualTo(5);
    for (int owner = 0; owner < 5; owner++) {
      final int partition = owner;
      assertThat(result.assignments()).filteredOn(route -> route.partitionId() == partition)
          .hasSize(400);
    }
    assertThatThrownBy(() -> allocator.allocate(
        java.util.stream.IntStream.range(0, 2_001)
            .mapToObj(index -> eligible("XTAI", "%04d".formatted(index)))
            .toList()))
        .isInstanceOf(MarketReferenceValidationException.class)
        .hasMessageContaining("2,000");
  }

  private ArtifactInstrument eligible(String venueMic, String symbol) {
    return new ArtifactInstrument(
        new InstrumentRef(venueMic, symbol),
        InstrumentEligibility.ELIGIBLE,
        null,
        "regular-board-common-stock",
        10_000_000L,
        9_000_000L,
        11_000_000L);
  }
}
