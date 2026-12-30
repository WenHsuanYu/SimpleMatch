package com.simplematch.marketreference;

import java.util.Objects;

/** Complete known-instrument facts, with routing deliberately held in a separate section. */
public record ArtifactInstrument(
    InstrumentRef instrument,
    InstrumentEligibility eligibility,
    String ineligibilityReason,
    String marketRuleId,
    PriceBand priceBand) {
  /** Validates the contextual facts that do not depend on final-release state. */
  public ArtifactInstrument {
    Objects.requireNonNull(instrument, "instrument is required");
    Objects.requireNonNull(eligibility, "instrument eligibility is required");
    if (priceBand != null && priceBand.isEmpty()) {
      priceBand = null;
    }
    if (eligibility == InstrumentEligibility.ELIGIBLE) {
      if (marketRuleId == null || marketRuleId.isBlank()) {
        throw new MarketReferenceValidationException("eligible instrument market rule is required");
      }
      if (ineligibilityReason != null && !ineligibilityReason.isBlank()) {
        throw new MarketReferenceValidationException(
            "eligible instrument cannot have an ineligibility reason");
      }
    } else {
      if (ineligibilityReason == null || ineligibilityReason.isBlank()) {
        throw new MarketReferenceValidationException("unsupported instrument reason is required");
      }
      if (marketRuleId != null || priceBand != null) {
        throw new MarketReferenceValidationException(
            "unsupported instrument must not contain tradable rule or price facts");
      }
    }
  }

  /** Creates an eligible instrument with its market rule and optional daily price band. */
  public static ArtifactInstrument eligible(
      InstrumentRef instrument, String marketRuleId, PriceBand priceBand) {
    return new ArtifactInstrument(
        instrument, InstrumentEligibility.ELIGIBLE, null, marketRuleId, priceBand);
  }

  /** Creates an unsupported instrument with its mandatory ineligibility reason. */
  public static ArtifactInstrument unsupported(
      InstrumentRef instrument, String ineligibilityReason) {
    return new ArtifactInstrument(
        instrument, InstrumentEligibility.UNSUPPORTED, ineligibilityReason, null, null);
  }

  /** Returns the reference price in minor units, or {@code null} when absent. */
  public Long referencePriceUnits() {
    return priceBand == null ? null : priceBand.referencePriceUnits();
  }

  /** Returns the lower daily price limit in minor units, or {@code null} when absent. */
  public Long lowerPriceLimitUnits() {
    return priceBand == null ? null : priceBand.lowerPriceLimitUnits();
  }

  /** Returns the upper daily price limit in minor units, or {@code null} when absent. */
  public Long upperPriceLimitUnits() {
    return priceBand == null ? null : priceBand.upperPriceLimitUnits();
  }

  /** Daily reference price and price-limit band in minor currency units. */
  public record PriceBand(
      Long referencePriceUnits, Long lowerPriceLimitUnits, Long upperPriceLimitUnits) {
    /** Returns {@code null} when all three price fields are absent. */
    public static PriceBand ofNullable(
        Long referencePriceUnits, Long lowerPriceLimitUnits, Long upperPriceLimitUnits) {
      if (referencePriceUnits == null
          && lowerPriceLimitUnits == null
          && upperPriceLimitUnits == null) {
        return null;
      }
      return new PriceBand(referencePriceUnits, lowerPriceLimitUnits, upperPriceLimitUnits);
    }

    boolean isEmpty() {
      return referencePriceUnits == null
          && lowerPriceLimitUnits == null
          && upperPriceLimitUnits == null;
    }
  }
}
