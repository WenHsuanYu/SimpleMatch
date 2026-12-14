package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Keeps plaintext credential material out of the generated policy and diagnostics. */
class KubernetesQueryCredentialsTest {
  @Test
  void doesNotExposeBearerMaterialInPolicyOrGenerationDescription() throws Exception {
    final var credentials = new KubernetesQueryCredentials(UUID.randomUUID(), UUID.randomUUID());
    final String dsn = "postgres://localhost/test";
    final String policy = credentials.secret(dsn).get("query-service.properties");
    for (String token : credentials.tokens().values()) {
      assertFalse(policy.contains(token));
    }
    for (var generation : List.of(credentials.replacement(2), credentials.replacement(3))) {
      final String replacement = generation.secret().get("query-service.properties");
      for (String token : generation.tokens().values()) {
        assertFalse(replacement.contains(token));
        assertFalse(generation.toString().contains(token));
      }
      assertFalse(generation.toString().contains(dsn));
    }
  }
}
