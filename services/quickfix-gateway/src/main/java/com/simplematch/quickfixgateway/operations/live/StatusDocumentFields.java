package com.simplematch.quickfixgateway.operations.live;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/** Strict typed reads shared by the internal status document decoders. */
final class StatusDocumentFields {
  private StatusDocumentFields() {}

  static Map<Integer, Long> longMap(JsonNode root, String field) {
    final JsonNode value = requiredObject(root, field);
    final Map<Integer, Long> result = new HashMap<>();
    value.properties()
        .forEach(
            entry -> {
              if (!entry.getValue().isIntegralNumber() || !entry.getValue().canConvertToLong()) {
                throw new IllegalStateException(
                    field + " cannot convert to a signed 64-bit integer");
              }
              final int key;
              try {
                key = Integer.parseInt(entry.getKey());
              } catch (NumberFormatException invalid) {
                throw new IllegalStateException(
                    field + " contains a non-integer key: " + entry.getKey(), invalid);
              }
              result.put(key, entry.getValue().longValue());
            });
    return Map.copyOf(result);
  }

  static JsonNode requiredObject(JsonNode root, String field) {
    final JsonNode value = root.get(field);
    if (value == null || !value.isObject()) {
      throw new IllegalStateException("Status field must be a JSON object: " + field);
    }
    return value;
  }

  static String requiredText(JsonNode root, String field) {
    final JsonNode value = root.get(field);
    if (value == null || !value.isString() || value.stringValue().isBlank()) {
      throw new IllegalStateException("Status field must be a nonblank JSON string: " + field);
    }
    return value.stringValue();
  }

  static boolean requiredBoolean(JsonNode root, String field) {
    final JsonNode value = root.get(field);
    if (value == null || !value.isBoolean()) {
      throw new IllegalStateException("Status field must be a JSON boolean: " + field);
    }
    return value.booleanValue();
  }

  static int requiredInt(JsonNode root, String field) {
    final JsonNode value = root.get(field);
    if (value == null || !value.isIntegralNumber() || !value.canConvertToInt()) {
      throw new IllegalStateException(
          "Status field must convert to a signed 32-bit integer: " + field);
    }
    return value.intValue();
  }

  static long requiredLong(JsonNode root, String field) {
    final JsonNode value = root.get(field);
    if (value == null || !value.isIntegralNumber() || !value.canConvertToLong()) {
      throw new IllegalStateException(
          "Status field must convert to a signed 64-bit integer: " + field);
    }
    return value.longValue();
  }

  static Instant requiredInstant(JsonNode root, String field) {
    try {
      return Instant.parse(requiredText(root, field));
    } catch (RuntimeException failure) {
      throw new IllegalStateException(
          "Status field must be an ISO-8601 timestamp: " + field, failure);
    }
  }
}
