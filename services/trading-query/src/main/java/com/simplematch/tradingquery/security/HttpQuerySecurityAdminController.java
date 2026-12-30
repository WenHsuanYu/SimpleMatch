package com.simplematch.tradingquery.security;

import java.time.Clock;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Operator-authenticated HTTP boundary for provisioning Query principals and credentials. */
@RestController
@RequestMapping("/internal/security")
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
public final class HttpQuerySecurityAdminController {
  private final JdbcQuerySecurityStore store;
  private final Clock clock;

  /** Creates the admin provisioning controller. */
  public HttpQuerySecurityAdminController(JdbcQuerySecurityStore store, Clock clock) {
    this.store = store;
    this.clock = clock;
  }

  /** Idempotently upserts a Query principal and replaces its account grants. */
  @PutMapping("/principals/{principalId}")
  public ResponseEntity<?> upsertPrincipal(
      @PathVariable String principalId, @RequestBody PrincipalRequest request) {
    if (request == null) {
      return ResponseEntity.badRequest().build();
    }
    final JdbcQuerySecurityStore.PrincipalCommand command;
    try {
      command =
          JdbcQuerySecurityStore.PrincipalCommand.fromRaw(
              principalId, request.status(), request.operationsRead(), request.accountGrants());
    } catch (IllegalArgumentException invalid) {
      return ResponseEntity.badRequest().build();
    }
    final JdbcQuerySecurityStore.PrincipalRecord saved =
        store.upsertPrincipal(command, clock.millis());
    return ResponseEntity.ok(
        new PrincipalResponse(
            saved.principalId(),
            saved.status().name(),
            saved.operationsRead(),
            saved.accountGrants().stream().map(UUID::toString).sorted().toList(),
            saved.policyVersion()));
  }

  /** Idempotently upserts a Query Bearer credential verifier bound to an existing principal. */
  @PutMapping("/credentials/{credentialId}")
  public ResponseEntity<?> upsertCredential(
      @PathVariable String credentialId, @RequestBody CredentialRequest request) {
    if (request == null || request.expiresAt() == null) {
      return ResponseEntity.badRequest().build();
    }
    final JdbcQuerySecurityStore.CredentialCommand command;
    try {
      command =
          new JdbcQuerySecurityStore.CredentialCommand(
              credentialId,
              request.principalId(),
              request.sha256(),
              request.enabled(),
              Instant.parse(request.expiresAt()));
    } catch (DateTimeParseException | IllegalArgumentException invalid) {
      return ResponseEntity.badRequest().build();
    }
    try {
      final JdbcQuerySecurityStore.CredentialRecord saved = store.upsertCredential(command);
      return ResponseEntity.ok(
          new CredentialResponse(
              saved.credentialId(),
              saved.principalId(),
              saved.enabled(),
              saved.expiresAt().toString()));
    } catch (JdbcQuerySecurityStore.UnknownPrincipalException missing) {
      return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
    } catch (JdbcQuerySecurityStore.DuplicateVerifierException conflict) {
      return ResponseEntity.status(HttpStatus.CONFLICT).build();
    }
  }

  /** Request payload for upserting a principal. */
  public record PrincipalRequest(
      String status, boolean operationsRead, List<String> accountGrants) {}

  /** Response payload for an upserted principal. */
  public record PrincipalResponse(
      String principalId,
      String status,
      boolean operationsRead,
      List<String> accountGrants,
      long policyVersion) {}

  /** Request payload for upserting a credential verifier. */
  public record CredentialRequest(
      String principalId, String sha256, boolean enabled, String expiresAt) {}

  /** Response payload for an upserted credential (never returns verifier hash). */
  public record CredentialResponse(
      String credentialId, String principalId, boolean enabled, String expiresAt) {}
}
