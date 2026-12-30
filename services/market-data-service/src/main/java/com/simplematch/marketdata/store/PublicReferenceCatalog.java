package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.BookSnapshot.Instrument;
import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.marketreference.ArtifactChecksum;
import com.simplematch.marketreference.ArtifactInstrument;
import com.simplematch.marketreference.InstrumentEligibility;
import com.simplematch.marketreference.MarketReferenceArtifactValidator;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.VerifiedMarketReferenceArtifact;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Immutable catalog of approved public instruments, price bands, and immediately-preceding
 * complete-day Previous Close prices for one pinned trading day.
 *
 * <p>Reuses the approved {@code MarketReferenceArtifact} directly without exposing routing
 * internals or duplicating artifact validation rules.
 */
final class PublicReferenceCatalog {
  static final int MAX_PAGE_SIZE = 1000;
  private static final int CHANGE_PERCENT_SCALE = 4;
  private static final BigDecimal ONE_HUNDRED = BigDecimal.valueOf(100);

  private final LocalDate tradingDay;
  private final String tradingSessionId;
  private final List<PublicInstrument> orderedInstruments;
  private final Map<Instrument, PublicInstrument> byInstrument;

  private PublicReferenceCatalog(
      LocalDate tradingDay,
      String tradingSessionId,
      List<PublicInstrument> orderedInstruments) {
    this.tradingDay = tradingDay;
    this.tradingSessionId = tradingSessionId;
    this.orderedInstruments = List.copyOf(orderedInstruments);
    final Map<Instrument, PublicInstrument> indexed = new LinkedHashMap<>();
    for (var item : this.orderedInstruments) {
      indexed.put(item.instrument(), item);
    }
    this.byInstrument = Map.copyOf(indexed);
  }

  /** Approved daily reference price and symmetric/asymmetric lower and upper limits. */
  record PriceBand(
      long referencePriceUnits, long lowerPriceLimitUnits, long upperPriceLimitUnits) {
    PriceBand {
      if (lowerPriceLimitUnits <= 0 || referencePriceUnits <= lowerPriceLimitUnits
          || upperPriceLimitUnits <= referencePriceUnits) {
        throw new IllegalArgumentException("Approved price band ordering is invalid");
      }
    }
  }

  /** One eligible approved public instrument with its price band and optional previous close. */
  record PublicInstrument(
      LocalDate tradingDay,
      Instrument instrument,
      String marketRuleId,
      PriceBand priceBand,
      Optional<Long> previousClosePriceUnits) {
    PublicInstrument {
      Objects.requireNonNull(tradingDay, "tradingDay");
      Objects.requireNonNull(instrument, "instrument");
      Objects.requireNonNull(marketRuleId, "marketRuleId");
      Objects.requireNonNull(priceBand, "priceBand");
      Objects.requireNonNull(previousClosePriceUnits, "previousClosePriceUnits");
    }
  }

  /** Trade-derived delta and exact percentage relative to today's Reference Price. */
  record PriceChange(long priceUnits, String percent) {
    PriceChange {
      Objects.requireNonNull(percent, "percent");
    }
  }

  /** Derived display price and exact reference-based change/percentage for one quote snapshot. */
  record DerivedPricing(
      Optional<PriceBand> priceBand,
      Optional<Long> previousClosePriceUnits,
      Optional<Long> displayPriceUnits,
      Optional<PriceChange> change) {}

  /** Keyset cursor over deterministic {@code (venue_mic, symbol)} instrument order. */
  record InstrumentCursor(String venueMic, String symbol) {
    InstrumentCursor {
      new Instrument(venueMic, symbol);
    }
  }

  /** Validated bounded query over eligible public instruments. */
  record InstrumentQuery(
      LocalDate tradingDay,
      Optional<String> venueMic,
      int pageSize,
      Optional<InstrumentCursor> cursor) {
    InstrumentQuery {
      Objects.requireNonNull(tradingDay, "trading_day is required");
      Objects.requireNonNull(venueMic, "venueMic");
      venueMic.ifPresent(venue -> {
        if (!"XTAI".equals(venue) && !"ROCO".equals(venue)) {
          throw new IllegalArgumentException("venue_mic must be XTAI or ROCO");
        }
      });
      if (pageSize <= 0 || pageSize > MAX_PAGE_SIZE) {
        throw new IllegalArgumentException(
            "page_size must be between 1 and " + MAX_PAGE_SIZE);
      }
      Objects.requireNonNull(cursor, "cursor");
    }
  }

  /** Bounded page of eligible approved public instruments. */
  record InstrumentPage(
      List<PublicInstrument> instruments, Optional<InstrumentCursor> nextCursor) {}

  /** Loads and verifies the pinned artifact from disk and resolves prior completed-day closes. */
  static PublicReferenceCatalog load(
      Path artifactPath,
      Generation generation,
      DataSource dataSource,
      Duration queryTimeout) {
    Objects.requireNonNull(artifactPath, "artifactPath");
    Objects.requireNonNull(generation, "generation");
    Objects.requireNonNull(dataSource, "dataSource");
    final byte[] rawBytes;
    try {
      rawBytes = Files.readAllBytes(artifactPath);
    } catch (IOException unreadable) {
      throw new IllegalStateException(
          "Market Data cannot read approved market reference artifact: " + artifactPath,
          unreadable);
    }
    return fromBytes(rawBytes, generation, dataSource, queryTimeout);
  }

  /** Verifies artifact bytes against the pinned generation and loads prior completed-day closes. */
  static PublicReferenceCatalog fromBytes(
      byte[] rawBytes,
      Generation generation,
      DataSource dataSource,
      Duration queryTimeout) {
    final String actualSha256 = ArtifactChecksum.sha256(rawBytes);
    if (!generation.artifactSha256().equals(actualSha256)) {
      throw new IllegalStateException(
          "Market Reference artifact SHA-256 does not match pinned Market Data generation");
    }
    final var profile = MatchingTopologyProfile.fromPartitionCount(generation.partitionCount());
    final VerifiedMarketReferenceArtifact verified = new MarketReferenceArtifactValidator()
        .verifyStartup(rawBytes, generation.artifactDay(), profile);
    if (!generation.routingAlgorithmVersion().equals(
        verified.artifact().metadata().routingAlgorithmVersion())) {
      throw new IllegalStateException(
          "Market Reference artifact routingAlgorithmVersion does not match pinned generation");
    }
    final Map<Instrument, Long> previousCloses = loadPreviousCloses(
        generation.artifactDay(), dataSource, queryTimeout);
    final List<PublicInstrument> eligible = verified.artifact().marketSnapshot().instruments()
        .stream()
        .filter(item -> item.eligibility() == InstrumentEligibility.ELIGIBLE)
        .map(item -> toPublicInstrument(generation.artifactDay(), item, previousCloses))
        .sorted(Comparator
            .comparing((PublicInstrument p) -> p.instrument().venueMic())
            .thenComparing(p -> p.instrument().symbol()))
        .toList();
    return new PublicReferenceCatalog(
        generation.artifactDay(), generation.tradingSessionId(), eligible);
  }

  LocalDate tradingDay() {
    return tradingDay;
  }

  String tradingSessionId() {
    return tradingSessionId;
  }

  List<PublicInstrument> allInstruments() {
    return orderedInstruments;
  }

  Optional<PublicInstrument> find(Instrument instrument) {
    return Optional.ofNullable(byInstrument.get(instrument));
  }

  /** Returns one bounded keyset page of public instruments for the pinned trading day. */
  Optional<InstrumentPage> listInstruments(InstrumentQuery query) {
    if (!tradingDay.equals(query.tradingDay())) {
      return Optional.empty();
    }
    final List<PublicInstrument> matching = orderedInstruments.stream()
        .filter(item -> query.venueMic().isEmpty()
            || query.venueMic().get().equals(item.instrument().venueMic()))
        .filter(item -> query.cursor().isEmpty()
            || compareInstrument(item.instrument(), query.cursor().get()) > 0)
        .limit(query.pageSize() + 1L)
        .toList();
    final boolean hasMore = matching.size() > query.pageSize();
    final List<PublicInstrument> page = hasMore
        ? List.copyOf(matching.subList(0, query.pageSize()))
        : List.copyOf(matching);
    final Optional<InstrumentCursor> nextCursor = hasMore
        ? Optional.of(new InstrumentCursor(
            page.getLast().instrument().venueMic(), page.getLast().instrument().symbol()))
        : Optional.empty();
    return Optional.of(new InstrumentPage(page, nextCursor));
  }

  /** Computes reference/limit/previous-close/display-price/change fields for one snapshot. */
  DerivedPricing derivePricing(BookSnapshot snapshot) {
    final PublicInstrument ref = byInstrument.get(snapshot.instrument());
    final Optional<PriceBand> band = ref == null
        ? Optional.empty() : Optional.of(ref.priceBand());
    final Optional<Long> previousClose = ref == null
        ? Optional.empty() : ref.previousClosePriceUnits();

    // Display Price fallback: last actual trade > previous close > current reference > absent.
    final Optional<Long> displayPrice;
    if (snapshot.lastTrade().isPresent()) {
      displayPrice = Optional.of(snapshot.lastTrade().get().priceUnits());
    } else if (previousClose.isPresent()) {
      displayPrice = previousClose;
    } else {
      displayPrice = band.map(PriceBand::referencePriceUnits);
    }

    // Trade-derived change and percentage are absent until an actual trade occurs.
    final Optional<PriceChange> change;
    if (snapshot.lastTrade().isPresent() && band.isPresent()) {
      final long lastPrice = snapshot.lastTrade().get().priceUnits();
      final long refPrice = band.get().referencePriceUnits();
      final long delta = Math.subtractExact(lastPrice, refPrice);
      final String percent = BigDecimal.valueOf(delta)
          .multiply(ONE_HUNDRED)
          .divide(BigDecimal.valueOf(refPrice), CHANGE_PERCENT_SCALE, RoundingMode.HALF_UP)
          .toPlainString();
      change = Optional.of(new PriceChange(delta, percent));
    } else {
      change = Optional.empty();
    }
    return new DerivedPricing(band, previousClose, displayPrice, change);
  }

  private static PublicInstrument toPublicInstrument(
      LocalDate tradingDay,
      ArtifactInstrument item,
      Map<Instrument, Long> previousCloses) {
    final var instrument = new Instrument(
        item.instrument().venueMic(), item.instrument().symbol());
    final var band = new PriceBand(
        item.referencePriceUnits(), item.lowerPriceLimitUnits(), item.upperPriceLimitUnits());
    return new PublicInstrument(
        tradingDay,
        instrument,
        item.marketRuleId(),
        band,
        Optional.ofNullable(previousCloses.get(instrument)));
  }

  private static Map<Instrument, Long> loadPreviousCloses(
      LocalDate tradingDay, DataSource dataSource, Duration queryTimeout) {
    final var completedDays = new CompletedDayProofService(dataSource, queryTimeout);
    final Optional<LocalDate> priorDay =
        completedDays.findImmediatelyPrecedingCompletedDay(tradingDay);
    if (priorDay.isEmpty()) {
      return Map.of();
    }
    final var jdbcClient = JdbcClient.create(dataSource);
    final int timeoutSeconds = JdbcTransactionDeadline.toQueryTimeoutSeconds(queryTimeout);
    final Map<Instrument, Long> closes = new HashMap<>();
    jdbcClient.sql(
            """
            SELECT DISTINCT ON (venue_mic, symbol) venue_mic, symbol, price_units
            FROM market_data.market_data_trades
            WHERE trading_day = :priorDay
            ORDER BY venue_mic, symbol, source_offset_value DESC
            """)
        .param("priorDay", priorDay.get())
        .withQueryTimeout(timeoutSeconds)
        .query((rows, ignored) -> {
          closes.put(new Instrument(rows.getString(1), rows.getString(2)), rows.getLong(3));
          return null;
        })
        .list();
    return Map.copyOf(closes);
  }

  private static int compareInstrument(Instrument instrument, InstrumentCursor cursor) {
    final int venueOrder = instrument.venueMic().compareTo(cursor.venueMic());
    return venueOrder != 0 ? venueOrder : instrument.symbol().compareTo(cursor.symbol());
  }
}
