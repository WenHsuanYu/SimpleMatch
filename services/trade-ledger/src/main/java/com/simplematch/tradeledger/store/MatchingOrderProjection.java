package com.simplematch.tradeledger.store;

import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.proto.v1.Side;

/** Immutable order projection values derived from one validated Matching Event. */
record MatchingOrderProjection(
    String orderId,
    String accountId,
    InstrumentRef instrument,
    Side side,
    String status,
    FillQuantities quantities) {
  /** Cumulative and remaining share quantities for an order projection. */
  record FillQuantities(long cumulativeShares, long leavesShares) {}
}
