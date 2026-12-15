package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests the real external Matching fleet gate against isolated Kubernetes JSON responses. */
class MatchingFleetLiveSafetyTest {
  private static final String DIGEST = "test@sha256:" + "1".repeat(64);
  private final ObjectMapper json = new ObjectMapper();
  private final Map<String, String> responses = new HashMap<>();

  @TempDir Path temporary;

  @Test
  void verifiesAllOwnersAndFailsClosedOnIdentityStorageAndTimeDrift() throws Exception {
    final Path script = Path.of(System.getProperty("verificationRepoRoot"),
        "scripts/verify-matching-fleet-live.sh");
    final Path fakeKubectl = createFakeKubectl();
    response("FLEET_STATEFULSET", Map.of("spec", Map.of("replicas", 5)));
    writePods(DIGEST, false);
    writeLeases(Instant.now().toString());
    writePvcs();
    check(script, fakeKubectl, true, null);
    check(script, fakeKubectl, true, null, "--kubeconfig", "private-config",
        "--context", "kind-owned");
    check(script, fakeKubectl, false, "must be supplied together", "--context", "kind-owned");

    response("FLEET_STATEFULSET", Map.of("spec", Map.of("replicas", 15)));
    check(script, fakeKubectl, false, "must declare 5 replicas");
    response("FLEET_STATEFULSET", Map.of("spec", Map.of("replicas", 5)));

    var leases = (ObjectNode) json.readTree(responses.get("FLEET_LEASES"));
    ((ObjectNode) leases.path("items").get(0).path("spec")).put("holderIdentity",
        "matching-0:old-pod-uid:" + "1".repeat(32));
    response("FLEET_LEASES", leases);
    check(script, fakeKubectl, false, "different Lease holder");

    ((ObjectNode) leases.path("items").get(0).path("spec")).put("holderIdentity",
        "matching-0:uid-0");
    response("FLEET_LEASES", leases);
    check(script, fakeKubectl, false, "different Lease holder");

    writeLeases("2000-01-01T00:00:00Z");
    check(script, fakeKubectl, false, "expired");
    writeLeases(Instant.now().toString());

    writePods("test@sha256:" + "a".repeat(64), false);
    check(script, fakeKubectl, false, "real digest");
    writePods(DIGEST, true);
    check(script, fakeKubectl, false, "distinct nodes");
    check(script, fakeKubectl, true, null, "--allow-shared-node");
    writePods(DIGEST, false);

    var pvcs = (ObjectNode) json.readTree(responses.get("FLEET_PVCS"));
    ((ObjectNode) pvcs.path("items").get(0).path("spec"))
        .set("accessModes", json.valueToTree(List.of("ReadWriteOnce")));
    response("FLEET_PVCS", pvcs);
    check(script, fakeKubectl, false, "ReadWriteOncePod");

    writePvcs();
    responses.put("FLEET_STATEFULSET",
        responses.get("FLEET_STATEFULSET") + "\n{\"extra\":true}");
    check(script, fakeKubectl, false, "one JSON document");
  }

  private void writePods(String image, boolean sharedNode) throws Exception {
    final var pods = new ArrayList<Map<String, Object>>();
    for (int i = 0; i < 5; i++) {
      pods.add(Map.of("metadata", Map.of("name", "matching-" + i, "uid", "uid-" + i,
          "labels", Map.of("app.kubernetes.io/name", "matching",
              "apps.kubernetes.io/pod-index", Integer.toString(i))),
          "spec", Map.of("nodeName", sharedNode ? "same-node" : "node-" + i,
              "containers", List.of(Map.of("image", image))),
          "status", Map.of("conditions", List.of(Map.of("type", "Ready", "status", "True")))));
    }
    response("FLEET_PODS", Map.of("items", pods));
  }

  private void writeLeases(String renewTime) throws Exception {
    final var leases = new ArrayList<Map<String, Object>>();
    for (int i = 0; i < 5; i++) {
      leases.add(Map.of("metadata",
          Map.of("name", "matching-partition-" + (i < 10 ? "0" : "") + i),
          "spec", Map.of("holderIdentity", "matching-" + i + ":uid-" + i + ":" + "1".repeat(32),
              "leaseDurationSeconds", 15, "renewTime", renewTime)));
    }
    response("FLEET_LEASES", Map.of("items", leases));
  }

  private void writePvcs() throws Exception {
    final var pvcs = new ArrayList<Map<String, Object>>();
    for (int i = 0; i < 5; i++) {
      pvcs.add(Map.of("metadata", Map.of("name", "matching-baseline-matching-" + i),
          "spec", Map.of("accessModes", List.of("ReadWriteOncePod")),
          "status", Map.of("phase", "Bound")));
    }
    response("FLEET_PVCS", Map.of("items", pvcs));
  }

  private void response(String name, Object value) throws Exception {
    responses.put(name, json.writeValueAsString(value));
  }

  private Path createFakeKubectl() throws Exception {
    final Path stub = temporary.resolve("kubectl-fixture");
    Files.writeString(
        stub,
        """
        #!/bin/bash
        set -euo pipefail
        if [[ "${FLEET_PRIVATE_CONTEXT:-}" == true ]]; then
          [[ "$1" == --kubeconfig ]]
          [[ "$2" == private-config && "$3" == --context && "$4" == kind-owned ]]
          shift 4
        fi
        case "$*" in
          *"get statefulset "*) printf '%s\\n' "$FLEET_STATEFULSET" ;;
          *"get pods "*) printf '%s\\n' "$FLEET_PODS" ;;
          *"get leases "*) printf '%s\\n' "$FLEET_LEASES" ;;
          *"get pvc "*) printf '%s\\n' "$FLEET_PVCS" ;;
          *) exit 3 ;;
        esac
        """);
    Files.setPosixFilePermissions(stub, PosixFilePermissions.fromString("rwx------"));
    return stub;
  }

  private void check(Path script, Path fakeKubectl, boolean accepted, String expected,
      String... options)
      throws Exception {
    final Path output = temporary.resolve("fleet-result.log");
    final ProcessBuilder builder = new ProcessBuilder("bash", script.toString(),
        "--namespace", "synthetic", "--kubectl", fakeKubectl.toString());
    builder.command().addAll(List.of(options));
    builder.environment().putAll(responses);
    if (List.of(options).contains("--kubeconfig")) {
      builder.environment().put("FLEET_PRIVATE_CONTEXT", "true");
    }
    builder.redirectErrorStream(true);
    builder.redirectOutput(output.toFile());
    final Process process = builder.start();
    try {
      assertTrue(process.waitFor(10, TimeUnit.SECONDS), "fleet gate did not terminate");
      final String details = Files.readString(output);
      assertEquals(accepted, process.exitValue() == 0, details);
      if (expected != null) {
        assertTrue(details.contains(expected), details);
      }
    } finally {
      process.descendants().forEach(ProcessHandle::destroyForcibly);
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }
}
