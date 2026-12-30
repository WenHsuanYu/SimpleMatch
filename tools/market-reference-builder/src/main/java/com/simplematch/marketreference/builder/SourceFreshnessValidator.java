package com.simplematch.marketreference.builder;

import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Applies the fail-closed source-date contract before any artifact construction. */
final class SourceFreshnessValidator {
  private static final int MAXIMUM_COMPANY_SOURCE_AGE_DAYS = 7;

  void validate(
      LocalDate tradingDay,
      TradingCalendar calendar,
      List<CompanySourceParser.CompanySource> companySources,
      DailyPriceSources priceSources) {
    Objects.requireNonNull(tradingDay, "trading day is required");
    requireCalendarCoverage(tradingDay, calendar);
    final LocalDate priorTradingDay = calendar.priorTradingDay(tradingDay);
    requireTwseLastTradingDays(priceSources.twse().perInstrumentLastTradingDays(), priorTradingDay);
    requireDailyPriceDate(priceSources.tpex().uniformDocumentDate(), priorTradingDay, "TPEx");
    requireTwseRetrievalDate(priceSources.twseDocument(), tradingDay);
    requireFreshCompanySources(tradingDay, companySources);
  }

  record DailyPriceSources(
      RetrievedSource twseDocument,
      PriceSourceParser.PriceSource twse,
      PriceSourceParser.PriceSource tpex) {}

  private void requireTwseLastTradingDays(
      Set<LocalDate> lastTradingDays, LocalDate priorTradingDay) {
    for (LocalDate lastTradingDay : lastTradingDays) {
      if (lastTradingDay.isAfter(priorTradingDay)) {
        throw new MarketReferenceBuildException(
            "TWSE daily price source contains a future last-trading-day");
      }
    }
  }

  private void requireTwseRetrievalDate(
      RetrievedSource twseDailyLimitsDocument, LocalDate tradingDay) {
    final LocalDate retrievedDate =
        twseDailyLimitsDocument.retrievedAt().atZone(ZoneId.of("Asia/Taipei")).toLocalDate();
    if (!retrievedDate.equals(tradingDay)) {
      throw new MarketReferenceBuildException(
          "TWSE daily price source must be retrieved on the target trading day");
    }
  }

  private void requireCalendarCoverage(LocalDate tradingDay, TradingCalendar calendar) {
    if (!calendar.coversYear(tradingDay.getYear())) {
      throw new MarketReferenceBuildException(
          "official trading calendar does not cover trading year");
    }
    if (!calendar.isTradingDay(tradingDay)) {
      throw new MarketReferenceBuildException("requested day is not an official trading day");
    }
  }

  private void requireDailyPriceDate(
      LocalDate actualSourceDate, LocalDate priorTradingDay, String venueName) {
    if (!actualSourceDate.equals(priorTradingDay)) {
      throw new MarketReferenceBuildException(
          venueName + " daily price source must identify the prior trading day");
    }
  }

  private void requireFreshCompanySources(
      LocalDate tradingDay, List<CompanySourceParser.CompanySource> companySources) {
    final LocalDate oldestAllowed = tradingDay.minusDays(MAXIMUM_COMPANY_SOURCE_AGE_DAYS);
    for (CompanySourceParser.CompanySource source : companySources) {
      if (source.sourceDate().isBefore(oldestAllowed) || source.sourceDate().isAfter(tradingDay)) {
        throw new MarketReferenceBuildException("company source is stale or from the future");
      }
    }
  }
}
