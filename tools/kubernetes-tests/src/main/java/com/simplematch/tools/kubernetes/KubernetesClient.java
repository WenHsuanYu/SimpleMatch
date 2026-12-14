package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Uses an explicit private kubeconfig, context and namespace for every invocation. */
final class KubernetesClient {
  private final BoundedCommand commands;
  private final List<String> prefix;
  private final Path config;
  private final String context;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesClient(Path root, Path config, String context, String namespace) {
    commands = new BoundedCommand(root, Map.of());
    this.config = config;
    this.context = context;
    prefix =
        List.of(
            "kubectl",
            "--kubeconfig",
            config.toString(),
            "--context",
            context,
            "--namespace",
            namespace,
            "--request-timeout=20s");
  }

  BoundedCommand.Result execute(String input, Duration timeout, String... arguments)
      throws Exception {
    final var command = new ArrayList<>(prefix);
    command.addAll(List.of(arguments));
    return commands.run(command, input, timeout);
  }

  String run(String input, String... arguments) throws Exception {
    return execute(input, Duration.ofSeconds(45), arguments).checked();
  }

  JsonNode read(String... arguments) throws Exception {
    return find(arguments)
        .orElseThrow(() -> new IOException("required Kubernetes observation returned no object"));
  }

  JsonNode readWithin(Duration timeout, String... arguments) throws Exception {
    final String output = execute("", timeout, arguments).checked();
    if (output.isBlank()) {
      throw new IOException("required Kubernetes observation returned no object");
    }
    return json.readTree(output);
  }

  /** Represents kubectl --ignore-not-found absence without a parser-specific sentinel. */
  Optional<JsonNode> find(String... arguments) throws Exception {
    final String output = run("", arguments);
    return output.isBlank() ? Optional.empty() : Optional.of(json.readTree(output));
  }

  void requireControlPlane(Path evidence) throws Exception {
    commands
        .run(
            List.of(
                "bash",
                "scripts/lib/local-kind.sh",
                "control-plane-stability",
                config.toString(),
                context,
                evidence.toString()),
            "",
            Duration.ofSeconds(75))
        .checked();
  }

  /** Runs the retained fleet acceptance only against this client's explicitly pinned API. */
  void requireMatchingFleet(String namespace, String image, Path evidence) throws Exception {
    final var result = commands.run(List.of("bash", "scripts/verify-matching-fleet-live.sh",
        "--kubeconfig", config.toString(), "--context", context, "--namespace", namespace,
        "--statefulset", "matching", "--kubectl", "kubectl", "--allow-shared-node",
        "--allow-local-image", image), "", Duration.ofMinutes(2));
    Files.writeString(evidence, DiagnosticText.redact(result.output() + result.error()),
        java.nio.file.StandardOpenOption.CREATE_NEW);
    result.checked();
    final var identity = read("get", "pod,lease,pvc", "-o", "json");
    Files.writeString(evidence.resolveSibling(evidence.getFileName() + ".resources.json"),
        DiagnosticText.redact(identity).toPrettyString(),
        java.nio.file.StandardOpenOption.CREATE_NEW);
  }

  void create(JsonNode document) throws Exception {
    run(json.writeValueAsString(document), "create", "-f", "-");
  }

  /** Returns the server's atomic creation response, including its original resource UID. */
  JsonNode createNamespace(JsonNode document) throws Exception {
    final String response =
        run(json.writeValueAsString(document), "create", "--raw", "/api/v1/namespaces", "-f", "-");
    if (response.isBlank()) {
      throw new IOException("Kubernetes namespace creation returned no resource identity");
    }
    return json.readTree(response);
  }

  KubernetesPortForward forward(String resource, int remotePort, Path log) throws Exception {
    return forward(resource, remotePort, log, 0, Duration.ofSeconds(30));
  }

  /** Rebinds the retained client's endpoint after its original Pod is replaced. */
  KubernetesPortForward forward(
      String resource, int remotePort, Path log, int localPort, Duration budget) throws Exception {
    if (localPort < 0 || localPort > 65_535) {
      throw new IllegalArgumentException("local port is out of range");
    }
    final var command = new ArrayList<>(prefix);
    command.addAll(
        List.of(
            "port-forward",
            "--address=127.0.0.1",
            resource,
            (localPort == 0 ? "" : Integer.toString(localPort)) + ":" + remotePort));
    return KubernetesPortForward.start(command, log, remotePort, budget);
  }

  void waitFor(String condition, String object) throws Exception {
    execute("", Duration.ofMinutes(11), "wait", "--for=" + condition, object, "--timeout=600s")
        .checked();
  }
}
