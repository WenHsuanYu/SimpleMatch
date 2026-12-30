package com.simplematch.marketreference.builder;

import java.util.List;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Strict primitive JSON access shared by all official-source parsers. */
final class JsonRows {
  private final JsonMapper objectMapper = new JsonMapper();

  List<JsonNode> array(RetrievedSource source, String label) {
    try {
      final JsonNode root = objectMapper.readTree(source.content());
      if (root == null || !root.isArray() || root.isEmpty()) {
        throw new MarketReferenceBuildException(label + " must be a non-empty JSON array");
      }
      return root.valueStream().toList();
    } catch (JacksonException exception) {
      throw new MarketReferenceBuildException(label + " must be valid JSON", exception);
    }
  }

  String requiredText(JsonNode row, String fieldName, String label) {
    if (row == null || !row.isObject()) {
      throw new MarketReferenceBuildException(label + " contains a non-object row");
    }
    final JsonNode value = row.get(fieldName);
    if (value == null || !value.isString() || value.stringValue().isBlank()) {
      throw new MarketReferenceBuildException(label + " is missing textual field: " + fieldName);
    }
    return value.stringValue().trim();
  }

  String optionalText(JsonNode row, String fieldName) {
    final JsonNode value = row.get(fieldName);
    return value != null && value.isString() ? value.stringValue() : "";
  }
}
