package com.simplematch.marketreference.builder;

import java.time.LocalDate;
import java.util.Map;

/** Applies command-specific approval and source-selection requirements before build execution. */
final class MarketReferenceCommandLineValidator {
  MarketReferenceCommandLine validate(RawCommandLine raw) {
    validateSourceSelection(raw.command(), raw.values());
    validateCommandRequirements(raw.command(), raw.values());
    return MarketReferenceCommandLine.from(
        raw.command(), parseTradingDay(required(raw.values(), "trading-day")), raw.values());
  }

  String required(Map<String, String> values, String optionName) {
    final String value = values.get(optionName);
    if (value == null || value.isBlank()) {
      throw new MarketReferenceBuildException("missing required option: --" + optionName);
    }
    return value;
  }

  private void validateSourceSelection(String command, Map<String, String> values) {
    if (command.equals("derive-local") || command.equals("approve-local")) {
      validateApprovedSourceSelection(values);
      return;
    }
    validateOfficialSourceSelection(values);
  }

  private void validateApprovedSourceSelection(Map<String, String> values) {
    if (values.containsKey("source-dir") || values.containsKey("fetch-live")) {
      throw new MarketReferenceBuildException(
          "Use --source-artifact for Local commands. Do not use --source-dir or --fetch-live.");
    }
    required(values, "source-artifact");
    required(values, "expected-parent-sha256");
    if (values.containsKey("previous-artifact")
        != values.containsKey("expected-previous-sha256")) {
      throw new MarketReferenceBuildException(
          "Provide both --previous-artifact and --expected-previous-sha256, or provide neither.");
    }
  }

  private void validateOfficialSourceSelection(Map<String, String> values) {
    if (values.containsKey("source-artifact")
        || values.containsKey("expected-parent-sha256")
        || values.containsKey("expected-previous-sha256")
        || values.containsKey("expected-sha256")
        || values.containsKey("review-dir")) {
      throw new MarketReferenceBuildException(
          "Do not use Local-only derivation or approval options for Standard builds.");
    }
    final boolean sourceDirectory = values.containsKey("source-dir");
    final boolean fetchLive = values.containsKey("fetch-live");
    if (sourceDirectory == fetchLive) {
      throw new MarketReferenceBuildException(
          "provide exactly one of --source-dir or --fetch-live");
    }
  }

  private void validateCommandRequirements(String command, Map<String, String> values) {
    required(values, "trading-day");
    switch (command) {
      case "derive-local" -> validateLocalReviewOptions(values);
      case "approve-local" -> validateLocalApprovalOptions(values);
      case "candidate" -> required(values, "output-dir");
      case "final" -> {
        required(values, "approved-root");
        required(values, "approved-by");
      }
      default -> throw usage();
    }
  }

  private void validateLocalReviewOptions(Map<String, String> values) {
    required(values, "output-dir");
    if (values.containsKey("approved-root")
        || values.containsKey("approved-by")
        || values.containsKey("oci-data-image")
        || values.containsKey("review-dir")
        || values.containsKey("expected-sha256")) {
      throw new MarketReferenceBuildException(
          "Local derivation produces review-only output without operator approval");
    }
  }

  private void validateLocalApprovalOptions(Map<String, String> values) {
    required(values, "review-dir");
    required(values, "expected-sha256");
    required(values, "approved-root");
    required(values, "approved-by");
    if (values.containsKey("output-dir")) {
      throw new MarketReferenceBuildException(
          "Do not use --output-dir with --approve-local. Use --approved-root.");
    }
  }

  private LocalDate parseTradingDay(String value) {
    try {
      return LocalDate.parse(value);
    } catch (RuntimeException exception) {
      throw new MarketReferenceBuildException("--trading-day must be an ISO date", exception);
    }
  }

  static MarketReferenceBuildException usage() {
    return new MarketReferenceBuildException(
        "usage: candidate|final --trading-day YYYY-MM-DD "
            + "(--source-dir DIR|--fetch-live) [options], or derive-local "
            + "--trading-day YYYY-MM-DD --source-artifact FILE"
            + " --expected-parent-sha256 SHA256 --output-dir DIR"
            + ", or approve-local with --review-dir, --expected-sha256,"
            + " --approved-root and --approved-by");
  }
}
