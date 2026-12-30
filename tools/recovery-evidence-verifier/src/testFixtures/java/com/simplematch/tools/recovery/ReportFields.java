package com.simplematch.tools.recovery;

import tools.jackson.databind.JsonNode;

/** Typed access to required CDC fields. */
final class ReportFields {
  private ReportFields() {}

  static String text(JsonNode node, String field) {
    final JsonNode value = node.path(field);
    require(value.isString() && !value.stringValue().isBlank(), "Missing text: " + field);
    return value.stringValue();
  }

  static long longInteger(JsonNode node, String field) {
    final JsonNode value = node.path(field);
    require(value.isIntegralNumber() && value.canConvertToLong() && value.longValue() >= 0,
        "Invalid integer: " + field);
    return value.longValue();
  }

  static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }
}
