package com.simplematch.marketdatastreamer.stream;

import com.simplematch.contracts.DeterministicTextIdentity;
import com.simplematch.contracts.marketdata.runtime.v1.MarketDataSnapshot;
import com.simplematch.contracts.marketdata.runtime.v1.PriceLevel;
import java.util.HexFormat;
import java.util.List;

/** Validates the existing complete snapshot and source identity contract. */
final class MarketDataSnapshotValidation {
  private static final int MAX_LEVELS = 5;
  private static final int MAX_SOURCE_PARTITION = 14;

  private MarketDataSnapshotValidation() {}

  static boolean isValid(String key, MarketDataSnapshot snapshot) {
    return validProvenance(snapshot)
        && validInstrument(key, snapshot)
        && validBusinessView(snapshot)
        && snapshot.getEventId().equals(expectedEventId(snapshot));
  }

  private static boolean validProvenance(MarketDataSnapshot snapshot) {
    return snapshot.getSchemaVersion() == 1
        && snapshot.getIsSnapshot()
        && snapshot.getSourceMatchingEventId().matches("[0-9a-f]{64}")
        && !snapshot.getTradingSessionId().isBlank()
        && snapshot.getInstrumentSequence() > 0
        && snapshot.getSourcePartitionId() >= 0
        && snapshot.getSourcePartitionId() <= MAX_SOURCE_PARTITION
        && snapshot.getSourceKafkaOffset() >= 0
        && snapshot.getGeneratedAtUnixMs() >= 0;
  }

  private static boolean validInstrument(String key, MarketDataSnapshot snapshot) {
    final String venue = snapshot.getVenueMic();
    return ("XTAI".equals(venue) || "ROCO".equals(venue))
        && snapshot.getSymbol().matches("[A-Z0-9]{1,12}")
        && (venue + ":" + snapshot.getSymbol()).equals(key);
  }

  private static boolean validBusinessView(MarketDataSnapshot snapshot) {
    final long price = snapshot.getLastTradePriceUnits();
    final long quantity = snapshot.getLastTradeQuantityShares();
    final boolean validTrade =
        snapshot.getHasLastTrade() ? price > 0 && quantity > 0 : price == 0 && quantity == 0;
    return validTrade
        && validLevels(snapshot.getBidsList(), true)
        && validLevels(snapshot.getAsksList(), false);
  }

  private static boolean validLevels(List<PriceLevel> levels, boolean descending) {
    if (levels.size() > MAX_LEVELS) {
      return false;
    }
    long previous = 0;
    for (PriceLevel level : levels) {
      final long price = level.getPriceUnits();
      if (price <= 0 || level.getQuantityShares() <= 0
          || (previous != 0 && (descending ? price >= previous : price <= previous))) {
        return false;
      }
      previous = price;
    }
    return true;
  }

  private static String expectedEventId(MarketDataSnapshot snapshot) {
    return HexFormat.of().formatHex(
        DeterministicTextIdentity.sha256(
            "market-data-snapshot-v1",
            snapshot.getSourceMatchingEventId(),
            snapshot.getVenueMic(),
            snapshot.getSymbol()));
  }
}
