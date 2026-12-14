package com.simplematch.marketreference.builder;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.ArtifactInstrument;
import com.simplematch.marketreference.InstrumentEligibility;
import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.marketreference.SourceProvenance;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;

/** Reconciles official source documents into pure Phase 1 instrument facts. */
public final class OfficialMarketDataNormalizer {
  private final OfficialCompanySourceParser companyParser;
  private final OfficialPriceSourceParser priceParser;
  private final OfficialTradingCalendarParser calendarParser;
  private final OfficialSourceFreshnessValidator freshnessValidator;

  /** Creates a strict normalizer that has no Spring or trading-path dependency. */
  public OfficialMarketDataNormalizer(ObjectMapper objectMapper) {
    final var rows = new OfficialJsonRows(objectMapper);
    this.companyParser = new OfficialCompanySourceParser(rows);
    this.priceParser = new OfficialPriceSourceParser(rows);
    this.calendarParser = new OfficialTradingCalendarParser(rows);
    this.freshnessValidator = new OfficialSourceFreshnessValidator();
  }

  /**
   * Reconciles all official inputs for one final trading day.
   *
   * @param sources exact bounded official documents
   * @param tradingDay requested Asia/Taipei trading day
   * @return immutable deterministic normalized market data
   */
  public NormalizedOfficialMarketData normalize(
      OfficialMarketDataSources sources, LocalDate tradingDay) {
    Objects.requireNonNull(sources, "official source documents are required");
    Objects.requireNonNull(tradingDay, "trading day is required");
    final ParsedOfficialData parsed = parseSources(sources);
    freshnessValidator.validate(
        tradingDay,
        parsed.calendar(),
        sources.document(OfficialSourceType.TWSE_DAILY_LIMITS),
        parsed.twseCompanies(),
        parsed.tpexCompanies(),
        parsed.twsePrices(),
        parsed.tpexPrices());
    return new NormalizedOfficialMarketData(
        PhaseOneMarketRules.marketRules(),
        reconcileUniverse(parsed),
        sourceProvenance(sources, parsed, tradingDay));
  }

  private ParsedOfficialData parseSources(OfficialMarketDataSources sources) {
    return new ParsedOfficialData(
        companyParser.parseTwse(sources.document(OfficialSourceType.TWSE_COMPANIES)),
        companyParser.parseTpex(sources.document(OfficialSourceType.TPEX_COMPANIES)),
        priceParser.parseTwse(sources.document(OfficialSourceType.TWSE_DAILY_LIMITS)),
        priceParser.parseTpex(sources.document(OfficialSourceType.TPEX_DAILY_LIMITS)),
        calendarParser.parse(sources.document(OfficialSourceType.TWSE_TRADING_CALENDAR)));
  }

  private List<ArtifactInstrument> reconcileUniverse(ParsedOfficialData parsed) {
    final List<ArtifactInstrument> instruments = new ArrayList<>();
    instruments.addAll(
        reconcileVenue(parsed.twseCompanies(), parsed.twsePrices()));
    instruments.addAll(
        reconcileVenue(parsed.tpexCompanies(), parsed.tpexPrices()));
    return List.copyOf(instruments);
  }

  private List<ArtifactInstrument> reconcileVenue(
      OfficialCompanySourceParser.CompanySource companies,
      OfficialPriceSourceParser.PriceSource prices) {
    return new TreeSet<>(companies.symbols()).stream()
        .map(symbol -> instrument(companies, prices, symbol))
        .toList();
  }

  private ArtifactInstrument instrument(
      OfficialCompanySourceParser.CompanySource companies,
      OfficialPriceSourceParser.PriceSource prices,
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
    return new ArtifactInstrument(
        instrument, InstrumentEligibility.UNSUPPORTED, reason, null, null, null, null);
  }

  private ArtifactInstrument eligibleInstrument(InstrumentRef instrument, PriceFacts priceFacts) {
    return new ArtifactInstrument(
        instrument,
        InstrumentEligibility.ELIGIBLE,
        null,
        PhaseOneMarketRules.REGULAR_BOARD_COMMON_STOCK,
        priceFacts.referencePriceUnits(),
        priceFacts.lowerPriceLimitUnits(),
        priceFacts.upperPriceLimitUnits());
  }

  private List<SourceProvenance> sourceProvenance(
      OfficialMarketDataSources sources, ParsedOfficialData parsed, LocalDate tradingDay) {
    return List.of(
        provenance(
            sources.document(OfficialSourceType.TWSE_COMPANIES),
            parsed.twseCompanies().sourceDate()),
        provenance(
            sources.document(OfficialSourceType.TPEX_COMPANIES),
            parsed.tpexCompanies().sourceDate()),
        provenance(
            sources.document(OfficialSourceType.TWSE_DAILY_LIMITS),
            tradingDay),
        provenance(
            sources.document(OfficialSourceType.TPEX_DAILY_LIMITS),
            parsed.tpexPrices().uniformDocumentDate()),
        provenance(sources.document(OfficialSourceType.TWSE_TRADING_CALENDAR), tradingDay));
  }

  private SourceProvenance provenance(RetrievedOfficialSource source, LocalDate sourceDate) {
    return new SourceProvenance(
        source.sourceType().sourceId(),
        source.sourceUrl().toString(),
        sourceDate,
        source.retrievedAt().toEpochMilli(),
        source.contentSha256());
  }

  private record ParsedOfficialData(
      OfficialCompanySourceParser.CompanySource twseCompanies,
      OfficialCompanySourceParser.CompanySource tpexCompanies,
      OfficialPriceSourceParser.PriceSource twsePrices,
      OfficialPriceSourceParser.PriceSource tpexPrices,
      OfficialTradingCalendar calendar) {}
}
