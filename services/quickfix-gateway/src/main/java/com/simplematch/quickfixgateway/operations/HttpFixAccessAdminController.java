package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.config.GatewayOperationsProperties;
import com.simplematch.quickfixgateway.fix.FixClient;
import com.simplematch.quickfixgateway.fix.FixCounterparty;
import com.simplematch.quickfixgateway.fix.FixSessionAccess;
import com.simplematch.quickfixgateway.fix.JdbcFixAccessStore;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.Set;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Operator-authenticated HTTP boundary for provisioning DB-backed FIX Clients and sessions. */
@RestController
@RequestMapping("/operations")
@ConditionalOnProperty(
    name = "simplematch.quickfix-gateway.operations.http.enabled",
    havingValue = "true",
    matchIfMissing = false)
public final class HttpFixAccessAdminController {
  private final JdbcFixAccessStore store;
  private final FixSessionAccess sessionAccess;
  private final Clock clock;
  private final byte[] controlTokenBytes;

  /** Creates the FIX access provisioning controller using the Gateway control operator token. */
  public HttpFixAccessAdminController(
      JdbcFixAccessStore store,
      FixSessionAccess sessionAccess,
      Clock clock,
      GatewayOperationsProperties properties) {
    this.store = store;
    this.sessionAccess = sessionAccess;
    this.clock = clock;
    this.controlTokenBytes =
        properties.http().controlToken() == null
            ? new byte[0]
            : properties.http().controlToken().getBytes(StandardCharsets.UTF_8);
  }

  /** Idempotently upserts a business Client's broker/account ownership and reloads FIX access. */
  @PutMapping("/fix-clients/{clientId}")
  public ResponseEntity<FixClientResponse> upsertClient(
      @PathVariable String clientId,
      @RequestBody FixClientRequest request,
      @RequestHeader(value = HttpOperationsController.OPERATOR_TOKEN_HEADER, required = false)
          String suppliedToken) {
    authorize(suppliedToken);
    if (request == null) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "request body is required");
    }
    final FixClient client;
    try {
      client = new FixClient(clientId, request.brokerCodes(), request.accountIds());
    } catch (IllegalArgumentException | NullPointerException invalid) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, invalid.getMessage(), invalid);
    }
    try {
      store.upsertClient(client, request.active(), clock.millis());
    } catch (JdbcFixAccessStore.OwnershipConflictException conflict) {
      throw new ResponseStatusException(HttpStatus.CONFLICT, conflict.getMessage(), conflict);
    }
    reloadSnapshot();
    return ResponseEntity.ok(
        new FixClientResponse(
            client.clientId(), request.active(), client.brokerCodes(), client.accountIds()));
  }

  /** Idempotently upserts a FIX counterparty session (Argon2id hashed) and reloads FIX access. */
  @PutMapping("/fix-counterparties")
  public ResponseEntity<FixCounterpartyResponse> upsertCounterparty(
      @RequestBody FixCounterpartyRequest request,
      @RequestHeader(value = HttpOperationsController.OPERATOR_TOKEN_HEADER, required = false)
          String suppliedToken) {
    authorize(suppliedToken);
    if (request == null) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "request body is required");
    }
    final FixCounterparty counterparty;
    try {
      counterparty =
          new FixCounterparty(
              request.sessionId(), request.username(), request.password(), request.clientId());
    } catch (IllegalArgumentException invalid) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, invalid.getMessage(), invalid);
    }
    try {
      store.upsertCounterparty(counterparty, request.enabled(), clock.millis());
    } catch (JdbcFixAccessStore.UnknownClientException missing) {
      throw new ResponseStatusException(HttpStatus.NOT_FOUND, missing.getMessage(), missing);
    } catch (JdbcFixAccessStore.OwnershipConflictException conflict) {
      throw new ResponseStatusException(HttpStatus.CONFLICT, conflict.getMessage(), conflict);
    }
    reloadSnapshot();
    return ResponseEntity.ok(
        new FixCounterpartyResponse(request.sessionId(), request.clientId(), request.enabled()));
  }

  private void reloadSnapshot() {
    final JdbcFixAccessStore.AccessSnapshot snapshot = store.loadActiveSnapshot();
    sessionAccess.reload(snapshot.counterparties(), snapshot.clients());
  }

  private void authorize(String suppliedToken) {
    if (controlTokenBytes.length == 0
        || suppliedToken == null
        || !MessageDigest.isEqual(
            controlTokenBytes, suppliedToken.getBytes(StandardCharsets.UTF_8))) {
      throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "operator token is invalid");
    }
  }

  /** Request payload for upserting a FIX business Client. */
  public record FixClientRequest(
      boolean active, Set<String> brokerCodes, Set<String> accountIds) {}

  /** Response payload for an upserted FIX business Client. */
  public record FixClientResponse(
      String clientId, boolean active, Set<String> brokerCodes, Set<String> accountIds) {}

  /** Request payload for upserting a FIX counterparty session. */
  public record FixCounterpartyRequest(
      String sessionId, String clientId, String username, String password, boolean enabled) {}

  /** Response payload for an upserted FIX counterparty (never exposes username or password). */
  public record FixCounterpartyResponse(String sessionId, String clientId, boolean enabled) {}
}
