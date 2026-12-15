package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

class KubernetesRiskCredentialDenialTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void deletionRequiresTheExactRunOwnerUidAndVersion() throws Exception {
    assertEquals(java.util.Map.of("uid", "uid-1", "resourceVersion", "42"),
        KubernetesRiskCredentialDenial.secretDeletionPreconditions(
            JSON.readTree("[\"uid-1\",\"42\",{\"simplematch.io/verification-run\":\"run-1\"}]"),
            "run-1"));
    for (String observation : java.util.List.of(
        "[\"uid-1\",\"42\",{\"simplematch.io/verification-run\":\"foreign\"}]",
        "[\"\",\"42\",{\"simplematch.io/verification-run\":\"run-1\"}]",
        "[\"uid-1\",\"\",{\"simplematch.io/verification-run\":\"run-1\"}]",
        "[\"uid-1\",\"42\",{}]", "[\"uid-1\",\"42\"]",
        "[\"uid-1\",42,{\"simplematch.io/verification-run\":\"run-1\"}]")) {
      assertThrows(IllegalStateException.class, () ->
          KubernetesRiskCredentialDenial.secretDeletionPreconditions(
              JSON.readTree(observation), "run-1"));
    }
  }

  @Test
  void absentCredentialMustPreventTheNewWriterFromEverStarting() throws Exception {
    final var denied = (ObjectNode) JSON.readTree(
        """
        {"metadata":{"uid":"replacement"},"status":{
          "conditions":[{"type":"Ready","status":"False"}],
          "containerStatuses":[{"name":"risk-service","ready":false,
            "started":false,"restartCount":0,"state":{"waiting":{
              "reason":"CreateContainerConfigError",
              "message":"secret \\\"risk-service-secrets\\\" not found"}},"lastState":{}}]}}
        """);
    assertTrue(KubernetesRiskCredentialDenial.isDeniedReplacement(denied, "previous"));
    assertFalse(KubernetesRiskCredentialDenial.isDeniedReplacement(denied, "replacement"));
    final var unrelatedFailure = denied.deepCopy();
    ((ObjectNode) unrelatedFailure.at("/status/containerStatuses/0/state/waiting"))
        .put("message", "configmap \"unrelated\" not found");
    assertFalse(KubernetesRiskCredentialDenial.isDeniedReplacement(unrelatedFailure, "previous"));

    for (String field : java.util.List.of("restartCount", "containerID", "lastState", "started",
        "ready")) {
      final var previouslyStarted = denied.deepCopy();
      final var status = (ObjectNode) previouslyStarted.at("/status/containerStatuses/0");
      switch (field) {
        case "restartCount" -> status.put(field, 1);
        case "containerID" -> status.put(field, "containerd://old-writer");
        case "lastState" -> status.withObject(field).withObject("terminated").put("exitCode", 1);
        default -> status.put(field, true);
      }
      assertFalse(KubernetesRiskCredentialDenial.isDeniedReplacement(previouslyStarted, "previous"),
          field);
    }
  }
}
