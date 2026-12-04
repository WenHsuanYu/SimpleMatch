package com.simplematch.tools.kubernetes;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Map;
import java.util.regex.Pattern;

/** Interprets Kubernetes decimal/binary memory units as exact, rounded-up byte counts. */
final class LocalMemoryQuantities {
  private static final Pattern QUANTITY = Pattern.compile(
      "([0-9]+(?:\\.[0-9]+)?)(Ki|Mi|Gi|Ti|Pi|Ei|[kMGTPE]|)");
  private static final Map<String, Integer> EXPONENT = Map.ofEntries(
      Map.entry("Ki", 1), Map.entry("k", 1), Map.entry("Mi", 2), Map.entry("M", 2),
      Map.entry("Gi", 3), Map.entry("G", 3), Map.entry("Ti", 4), Map.entry("T", 4),
      Map.entry("Pi", 5), Map.entry("P", 5), Map.entry("Ei", 6), Map.entry("E", 6));

  private LocalMemoryQuantities() {}

  static long bytes(String quantity) {
    final var matcher = QUANTITY.matcher(quantity);
    if (!matcher.matches()) {
      throw new IllegalArgumentException("Invalid Kubernetes memory quantity: " + quantity);
    }
    try {
      final String suffix = matcher.group(2);
      final int base = suffix.endsWith("i") ? 1024 : 1000;
      return new BigDecimal(matcher.group(1))
          .multiply(BigDecimal.valueOf(base).pow(EXPONENT.getOrDefault(suffix, 0)))
          .setScale(0, RoundingMode.CEILING).longValueExact();
    } catch (ArithmeticException invalid) {
      throw new IllegalArgumentException("Memory quantity exceeds signed byte range", invalid);
    }
  }

}
