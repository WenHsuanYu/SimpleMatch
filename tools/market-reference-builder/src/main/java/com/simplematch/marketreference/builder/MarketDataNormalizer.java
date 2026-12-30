package com.simplematch.marketreference.builder;

import com.simplematch.marketreference.ArtifactInstrument;
import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.marketreference.SourceProvenance;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;

/** Reconciles official source documents into pure Phase 1 instrument facts. */
public final class MarketDataNormalizer {
  private final CompanySourceParser companyParser;
  private final PriceSourceParser priceParser;
  private final TradingCalendarParser calendarParser;
  private final SourceFreshnessValidator freshnessValidator;

  /** Creates a strict normalizer that has no Spring or trading-path dependency. */
  public MarketDataNormalizer() {
    final var rows = new JsonRows();
    this.companyParser = new CompanySourceParser(rows);
    this.priceParser = new PriceSourceParser(rows);
    this.calendarParser = new TradingCalendarParser(rows);
    this.freshnessValidator = new SourceFreshnessValidator();
  }

  /**
   * Reconciles all official inputs for one final trading day.
   *
   * @param sources exact bounded official documents
   * @param tradingDay requested Asia/Taipei trading day
   * @return immutable deterministic normalized market data
   */
  public NormalizedMarketData normalize(
      MarketDataSources sources, LocalDate tradingDay) {
    Objects.requireNonNull(sources, "official source documents are required");
    Objects.requireNonNull(tradingDay, "trading day is required");
    final ParsedMarketData parsed = parseSources(sources);
    freshnessValidator.validate(
        tradingDay,
        parsed.calendar(),
        List.of(parsed.twseCompanies(), parsed.tpexCompanies()),
        new SourceFreshnessValidator.DailyPriceSources(
            sources.document(SourceType.TWSE_DAILY_LIMITS),
            parsed.twsePrices(),
            parsed.tpexPrices()));
    return new NormalizedMarketData(
        PhaseOneMarketRules.marketRules(),
        reconcileUniverse(parsed),
        sourceProvenance(sources, parsed, tradingDay));
  }

  private ParsedMarketData parseSources(MarketDataSources sources) {
    return new ParsedMarketData(
        companyParser.parseTwse(sources.document(SourceType.TWSE_COMPANIES)),
        companyParser.parseTpex(sources.document(SourceType.TPEX_COMPANIES)),
        priceParser.parseTwse(sources.document(SourceType.TWSE_DAILY_LIMITS)),
        priceParser.parseTpex(sources.document(SourceType.TPEX_DAILY_LIMITS)),
        calendarParser.parse(sources.document(SourceType.TWSE_TRADING_CALENDAR)));
  }

  private List<ArtifactInstrument> reconcileUniverse(ParsedMarketData parsed) {
    final List<ArtifactInstrument> instruments = new ArrayList<>();
    instruments.addAll(
        reconcileVenue(parsed.twseCompanies(), parsed.twsePrices()));
    instruments.addAll(
        reconcileVenue(parsed.tpexCompanies(), parsed.tpexPrices()));
    return List.copyOf(instruments);
  }

  private List<ArtifactInstrument> reconcileVenue(
      CompanySourceParser.CompanySource companies,
      PriceSourceParser.PriceSource prices) {
    return new TreeSet<>(companies.symbols()).stream()
        .map(symbol -> instrument(companies, prices, symbol))
        .toList();
  }

  private ArtifactInstrument instrument(
      CompanySourceParser.CompanySource companies,
      PriceSourceParser.PriceSource prices,
      String symbol) {
    final InstrumentRef instrument = new InstrumentRef(companies.venueMic(), symbol);
    if (!isRegularBoardCommonStock(symbol)) {
      return unsupportedInstrument(instrument);
    }
    final PriceFacts priceFacts = prices.prices().get(symbol);
    if (priceFacts == null) {
      return unsupportedInstrument(instrument, "NO_CURRENT_PRICE_FACTS");
    }
    if (!priceFacts.hasUsablePriceBand()) {
      return unsupportedInstrument(instrument, "NO_TRADABLE_PRICE_BAND");
    }
    return eligibleInstrument(instrument, priceFacts);
  }

  private boolean isRegularBoardCommonStock(String symbol) {
    return symbol.matches("[0-8][0-9]{3}");
  }

  private ArtifactInstrument unsupportedInstrument(InstrumentRef instrument) {
    final String reason;
    if (instrument.symbol().startsWith("9")) {
      reason = "TDR";
    } else if (!instrument.symbol().matches("[0-9]{4}")) {
      reason = "NON_REGULAR_SYMBOL";
    } else {
      reason = "UNSUPPORTED_SECURITY_CLASS";
    }
    return unsupportedInstrument(instrument, reason);
  }

  private ArtifactInstrument unsupportedInstrument(InstrumentRef instrument, String reason) {
    return ArtifactInstrument.unsupported(instrument, reason);
  }

  private ArtifactInstrument eligibleInstrument(InstrumentRef instrument, PriceFacts priceFacts) {
    return ArtifactInstrument.eligible(
        instrument,
        PhaseOneMarketRules.REGULAR_BOARD_COMMON_STOCK,
        new ArtifactInstrument.PriceBand(
            priceFacts.referencePriceUnits(),
            priceFacts.lowerPriceLimitUnits(),
            priceFacts.upperPriceLimitUnits()));
  }

  private List<SourceProvenance> sourceProvenance(
      MarketDataSources sources, ParsedMarketData parsed, LocalDate tradingDay) {
    return List.of(
        provenance(
            sources.document(SourceType.TWSE_COMPANIES),
            parsed.twseCompanies().sourceDate()),
        provenance(
            sources.document(SourceType.TPEX_COMPANIES),
            parsed.tpexCompanies().sourceDate()),
        provenance(
            sources.document(SourceType.TWSE_DAILY_LIMITS),
            tradingDay),
        provenance(
            sources.document(SourceType.TPEX_DAILY_LIMITS),
            parsed.tpexPrices().uniformDocumentDate()),
        provenance(sources.document(SourceType.TWSE_TRADING_CALENDAR), tradingDay));
  }

  private SourceProvenance provenance(RetrievedSource source, LocalDate sourceDate) {
    return new SourceProvenance(
        source.sourceType().sourceId(),
        source.sourceUrl().toString(),
        sourceDate,
        source.retrievedAt().toEpochMilli(),
        source.contentSha256());
  }

  private record ParsedMarketData(
      CompanySourceParser.CompanySource twseCompanies,
      CompanySourceParser.CompanySource tpexCompanies,
      PriceSourceParser.PriceSource twsePrices,
      PriceSourceParser.PriceSource tpexPrices,
      TradingCalendar calendar) {}
}
