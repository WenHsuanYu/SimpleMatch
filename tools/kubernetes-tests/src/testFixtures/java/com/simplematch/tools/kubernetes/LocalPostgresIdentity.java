package com.simplematch.tools.kubernetes;

import java.util.UUID;

/** Identifies the disposable PostgreSQL database created for one verification run. */
final class LocalPostgresIdentity {
  private LocalPostgresIdentity() {}

  static String database(String runId) {
    return "simplematch_run_" + UUID.fromString(runId).toString().replace("-", "");
  }
}
