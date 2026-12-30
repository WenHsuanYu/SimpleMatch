package com.simplematch.marketreference.builder;

import com.simplematch.marketreference.MarketReferenceValidationException;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Clock;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Builds one immutable Market Reference artifact per trading day and selected topology. */
public final class MarketReferenceBuilderMain {
  private static final Set<String> VALUE_OPTIONS =
      Set.of("trading-day", "source-dir", "output-root", "partition-count");

  private MarketReferenceBuilderMain() {}

  /** Runs the offline daily builder and reports invalid input without a stack trace. */
  public static void main(String[] arguments) {
    try {
      run(arguments, Clock.systemUTC());
    } catch (MarketReferenceBuildException | MarketReferenceValidationException exception) {
      final var error = System.err;
      error.println("Market Reference build failed: " + exception.getMessage());
      System.exit(2);
    }
  }

  static void run(String[] arguments, Clock clock) {
    final Map<String, String> options = options(arguments);
    final LocalDate day = tradingDay(required(options, "trading-day"));
    final MatchingTopologyProfile topology = topology(required(options, "partition-count"));
    final Path root = Path.of(required(options, "output-root"));
    if (Files.exists(root.resolve(day.toString()), LinkOption.NOFOLLOW_LINKS)) {
      throw new MarketReferenceBuildException("daily artifact already exists for trading day");
    }
    final SourceTransport transport =
        options.containsKey("source-dir")
            ? new DirectorySourceTransport(Path.of(options.get("source-dir")), clock)
            : new HttpSourceTransport(HttpClient.newHttpClient(), clock);
    final MarketDataSources sources = retrieveAll(transport);
    final FinalArtifact artifact =
        new DailyMarketReferenceWorkflow(topology)
            .createFinal(sources, day);
    new DailyArtifactStore().write(root, artifact);
    final var output = System.out;
    output.println("Wrote immutable daily artifact for " + day
        + " with " + topology.partitionCount() + " partitions");
  }

  private static MarketDataSources retrieveAll(SourceTransport transport) {
    final Map<SourceType, RetrievedSource> documents =
        new EnumMap<>(SourceType.class);
    for (SourceType type : SourceType.values()) {
      documents.put(type, transport.retrieve(type));
    }
    return new MarketDataSources(documents);
  }

  private static Map<String, String> options(String[] arguments) {
    if (arguments == null || arguments.length == 0 || !"build".equals(arguments[0])) {
      throw usage();
    }
    final Map<String, String> values = new HashMap<>();
    for (int index = 1; index < arguments.length; index++) {
      final String argument = arguments[index];
      if (!argument.startsWith("--")) {
        throw usage();
      }
      final String name = argument.substring(2);
      if ("fetch-live".equals(name)) {
        if (values.putIfAbsent(name, "true") != null) {
          throw new MarketReferenceBuildException("duplicate option: " + argument);
        }
      } else if (VALUE_OPTIONS.contains(name)) {
        if (index + 1 >= arguments.length || arguments[index + 1].startsWith("--")) {
          throw new MarketReferenceBuildException("option requires a value: " + argument);
        }
        if (values.putIfAbsent(name, arguments[++index]) != null) {
          throw new MarketReferenceBuildException("duplicate option: " + argument);
        }
      } else {
        throw new MarketReferenceBuildException("unknown option: " + argument);
      }
    }
    if (values.containsKey("source-dir") == values.containsKey("fetch-live")) {
      throw new MarketReferenceBuildException(
          "provide exactly one of --source-dir or --fetch-live");
    }
    return Map.copyOf(values);
  }

  private static LocalDate tradingDay(String day) {
    try {
      return LocalDate.parse(day);
    } catch (DateTimeParseException invalid) {
      throw new MarketReferenceBuildException("--trading-day must be an ISO date", invalid);
    }
  }

  private static MatchingTopologyProfile topology(String count) {
    try {
      return MatchingTopologyProfile.fromPartitionCount(Integer.parseInt(count));
    } catch (NumberFormatException invalid) {
      throw new MarketReferenceBuildException("--partition-count must be 5 or 15", invalid);
    }
  }

  private static String required(Map<String, String> values, String name) {
    final String value = values.get(name);
    if (value == null || value.isBlank()) {
      throw new MarketReferenceBuildException("missing required option: --" + name);
    }
    return value;
  }

  private static MarketReferenceBuildException usage() {
    return new MarketReferenceBuildException(
        "usage: build --trading-day YYYY-MM-DD (--source-dir DIR|--fetch-live)"
            + " --partition-count 5|15 --output-root DIR");
  }
}
