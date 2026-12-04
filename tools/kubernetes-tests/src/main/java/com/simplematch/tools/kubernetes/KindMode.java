package com.simplematch.tools.kubernetes;

/** Restricts automated verification to a fresh disposable kind cluster. */
enum KindMode {
  DISPOSABLE;

  static KindMode parse(String value) {
    return switch (value) {
      case "disposable" -> DISPOSABLE;
      default -> throw new IllegalArgumentException(
          "Automated verification only supports kubernetesMode=disposable");
    };
  }

  static String namespace(String runId) {
    return "simplematch-s3-" + runId.substring(0, 12);
  }

  String cluster(String runId) {
    return namespace(runId);
  }

  String value() {
    return name().toLowerCase(java.util.Locale.ROOT);
  }
}
