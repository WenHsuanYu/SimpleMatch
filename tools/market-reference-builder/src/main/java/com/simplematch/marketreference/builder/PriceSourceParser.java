package com.simplematch.marketreference.builder;

import java.time.LocalDate;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;

/** Parses and validates official daily reference-price and price-limit documents. */
final class PriceSourceParser {
  private static final PriceSpec TWSE =
      new PriceSpec(
          "XTAI",
          "LastTradingDay",
          new PriceColumns("Code", "TodayOpeningRefPrice", "TodayLimitDown", "TodayLimitUp"),
          DateContract.PER_INSTRUMENT_LAST_TRADING_DAY,
          "TWSE daily price-limit source");
  private static final PriceSpec TPEX =
      new PriceSpec(
          "ROCO",
          "Date",
          new PriceColumns(
              "SecuritiesCompanyCode", "NextReferencePrice", "NextLimitDown", "NextLimitUp"),
          DateContract.UNIFORM_DOCUMENT_DATE,
          "TPEx daily price-limit source");
  private final JsonRows rows;

  PriceSourceParser(JsonRows rows) {
    this.rows = rows;
  }

  PriceSource parseTwse(RetrievedSource source) {
    return parse(source, TWSE);
  }

  PriceSource parseTpex(RetrievedSource source) {
    return parse(source, TPEX);
  }

  private PriceSource parse(
      RetrievedSource source, PriceSpec specification) {
    LocalDate uniformDocumentDate = null;
    final Set<LocalDate> perInstrumentLastTradingDays = new HashSet<>();
    final Map<String, PriceFacts> prices = new HashMap<>();
    for (JsonNode row : rows.array(source, specification.label())) {
      uniformDocumentDate =
          collectDate(
              uniformDocumentDate, perInstrumentLastTradingDays, row, specification);
      final String symbol =
          rows.requiredText(row, specification.columns().symbol(), specification.label());
      if (prices.put(symbol, priceFacts(row, specification)) != null) {
        throw new MarketReferenceBuildException(
            specification.label() + " contains a duplicate price instrument");
      }
    }
    return new PriceSource(
        specification.venueMic(),
        requireUniformDocumentDate(
            uniformDocumentDate, perInstrumentLastTradingDays, specification),
        perInstrumentLastTradingDays,
        prices);
  }

  private PriceFacts priceFacts(JsonNode row, PriceSpec specification) {
    final PriceColumns columns = specification.columns();
    return new PriceFacts(
        price(row, columns.reference(), specification),
        price(row, columns.lowerLimit(), specification),
        price(row, columns.upperLimit(), specification));
  }

  private long price(JsonNode row, String fieldName, PriceSpec specification) {
    return TwdUnits.parsePositive(
        rows.requiredText(row, fieldName, specification.label()), fieldName);
  }

  private LocalDate collectDate(
      LocalDate current,
      Set<LocalDate> perInstrumentLastTradingDays,
      JsonNode row,
      PriceSpec specification) {
    final LocalDate rowDate =
        DateParser.parse(
            rows.requiredText(row, specification.dateField(), specification.label()),
            specification.dateField());
    if (specification.dateContract() == DateContract.PER_INSTRUMENT_LAST_TRADING_DAY) {
      perInstrumentLastTradingDays.add(rowDate);
      return current;
    }
    if (current != null && !current.equals(rowDate)) {
      throw new MarketReferenceBuildException(
          specification.label() + " contains inconsistent source dates");
    }
    return rowDate;
  }

  private LocalDate requireUniformDocumentDate(
      LocalDate uniformDocumentDate,
      Set<LocalDate> perInstrumentLastTradingDays,
      PriceSpec specification) {
    if (specification.dateContract() == DateContract.PER_INSTRUMENT_LAST_TRADING_DAY) {
      if (perInstrumentLastTradingDays.isEmpty()) {
        throw new MarketReferenceBuildException(specification.label() + " contains no source date");
      }
      return null;
    }
    if (uniformDocumentDate == null) {
      throw new MarketReferenceBuildException(specification.label() + " contains no source date");
    }
    return uniformDocumentDate;
  }

  private record PriceColumns(
      String symbol, String reference, String lowerLimit, String upperLimit) {}

  private record PriceSpec(
      String venueMic,
      String dateField,
      PriceColumns columns,
      DateContract dateContract,
      String label) {}

  private enum DateContract {
    UNIFORM_DOCUMENT_DATE,
    PER_INSTRUMENT_LAST_TRADING_DAY
  }

  record PriceSource(
      String venueMic,
      LocalDate uniformDocumentDate,
      Set<LocalDate> perInstrumentLastTradingDays,
      Map<String, PriceFacts> prices) {
    PriceSource {
      perInstrumentLastTradingDays = Set.copyOf(perInstrumentLastTradingDays);
      prices = Map.copyOf(prices);
      if (uniformDocumentDate == null && perInstrumentLastTradingDays.isEmpty()) {
        throw new MarketReferenceBuildException("price source must declare a date contract");
      }
      if (uniformDocumentDate != null && !perInstrumentLastTradingDays.isEmpty()) {
        throw new MarketReferenceBuildException("price source cannot use two date contracts");
      }
    }
  }
}
