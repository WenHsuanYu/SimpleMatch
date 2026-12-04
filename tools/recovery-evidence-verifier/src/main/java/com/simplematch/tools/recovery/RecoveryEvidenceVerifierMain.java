package com.simplematch.tools.recovery;

import java.io.IOException;
import java.nio.file.Path;

/** Command interface for local recovery evidence. */
public final class RecoveryEvidenceVerifierMain {
  private RecoveryEvidenceVerifierMain() {}

  /**
   * Prints the checked local scope, or rejects the input with a nonzero exit status.
   *
   * @param arguments operation and its evidence files, or {@code --help}
   */
  public static void main(String[] arguments) {
    final var output = System.out;
    final var error = System.err;
    if (arguments.length == 1 && arguments[0].equals("--help")) {
      output.println("Usage: recovery-evidence-verifier OPERATION EVIDENCE_FILES");
      return;
    }
    try {
      final String result = execute(arguments);
      output.println(result);
    } catch (IOException | IllegalArgumentException failure) {
      error.println("Recovery evidence rejected: " + failure.getMessage());
      System.exit(1);
    }
  }

  private static String execute(String[] arguments) throws IOException {
    ReportFields.require(arguments.length > 0, "Provide a recovery operation.");
    return switch (arguments[0]) {
      case "dependency" -> {
        ReportFields.require(arguments.length == 3, "Provide a dependency and report file.");
        yield new DependencyRecoveryVerifier().verify(arguments[1], Path.of(arguments[2]));
      }
      case "cdc" -> CdcCommands.execute(arguments);
      default -> throw new IllegalArgumentException("Unknown recovery operation.");
    };
  }
}
