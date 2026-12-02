package com.simplematch.tools.kubernetes;

/** Constructs CRI commands with options preceding positional container identities. */
final class LocalMemoryCriCommand {
  private LocalMemoryCriCommand() {}

  static String[] inspect(String runtime) {
    // A trailing -o is parsed as a container ID by the kind node's crictl version.
    return new String[] {"crictl", "inspect", "-o", "json", runtime};
  }
}
