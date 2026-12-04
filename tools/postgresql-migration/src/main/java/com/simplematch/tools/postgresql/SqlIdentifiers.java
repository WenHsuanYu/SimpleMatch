package com.simplematch.tools.postgresql;

/** Validates grant-plan SQL identities without quoting or accepting executable SQL fragments. */
final class SqlIdentifiers {
  private SqlIdentifiers() {}

  static void checkName(final String name) {
    if (name == null || !name.matches("[a-z][a-z0-9_]*")) {
      throw new IllegalArgumentException("Invalid PostgreSQL object identifier");
    }
  }

  static void checkFunction(final String signature) {
    if (signature == null || !signature.matches("[a-z][a-z0-9_]*\\("
        + "(?:[a-z][a-z0-9_]*(?:\\.[a-z][a-z0-9_]*)?"
        + "(?:, ?[a-z][a-z0-9_]*(?:\\.[a-z][a-z0-9_]*)?)*)?\\)")) {
      throw new IllegalArgumentException("Invalid PostgreSQL function identity");
    }
  }

  static String qualified(final String schema, final String name) {
    checkName(schema);
    checkName(name);
    return "\"" + schema + "\".\"" + name + "\"";
  }
}
