package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Path;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.Test;

/** Protects collection of per-phase memory evidence from failing disposable CI runs. */
class RiskCommandCiArtifactContractTest {

  @Test
  void uploadedRiskEvidenceIncludesEachMemorySampleWithoutRelaxingTheVerdict() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final JsonNode workflow = new ObjectMapper(new YAMLFactory()).readTree(
        root.resolve(".github/workflows/ci-business-kind.yml").toFile());
    final JsonNode steps = workflow.at("/jobs/risk-command/steps");
    final JsonNode uploader = StreamSupport.stream(steps.spliterator(), false)
        .filter(step -> "Upload selected-run reports and redacted diagnostics"
            .equals(step.path("name").asText()))
        .findFirst().orElseThrow();
    assertEquals("always()", uploader.path("if").asText(),
        "Failed risk runs must still upload diagnostic artifacts");
    final String uploadedPaths = uploader.path("with").path("path").asText();
    final String evidence = "out/verification/kubernetes/ci-${{ github.run_id }}-"
        + "${{ github.run_attempt }}/";
    assertTrue(uploadedPaths.contains(evidence + "summary.json"),
        "A failing risk run must retain its summary");
    assertTrue(uploadedPaths.contains(evidence + "local-memory-*.json"),
        "A failing risk run must retain its per-phase memory observations");
    final String verdict = StreamSupport.stream(steps.spliterator(), false)
        .filter(step -> "Require complete selected-run verdict"
            .equals(step.path("name").asText()))
        .findFirst().orElseThrow().path("run").asText();
    assertTrue(verdict.contains(".status == \"PASS\" and .assertions == \"PASS\""
        + " and .diagnostics == \"PASS\" and .cleanup == \"PASS\""),
        "Uploading diagnostics must not weaken the required CI success verdict");
  }
}
