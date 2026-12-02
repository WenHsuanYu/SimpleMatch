package com.simplematch.marketdataprojection.unified.rebuild;

import com.simplematch.marketdataprojection.config.MarketDataProjectionProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Operator-authenticated Local-only entry point for a verified Unified projection rebuild. */
@RestController
@RequestMapping("/internal/unified-market-data")
@ConditionalOnProperty(
    name = {
        "simplematch.market-data-projection.unified.enabled",
        "simplematch.market-data-projection.rebuild.http-enabled"
    },
    havingValue = "true")
public final class UnifiedMarketDataRebuildController {
  /** Header carrying the externally provisioned Market Data operator token. */
  public static final String OPERATOR_TOKEN_HEADER = "X-SimpleMatch-Projection-Token";

  private final UnifiedMarketDataRebuildService service;
  private final byte[] operatorToken;

  /** Binds the existing operator token only when the Local Unified endpoint is enabled. */
  public UnifiedMarketDataRebuildController(
      UnifiedMarketDataRebuildService service, MarketDataProjectionProperties properties) {
    this.service = Objects.requireNonNull(service, "service");
    final String configuredToken = Objects.requireNonNull(properties, "properties")
        .rebuild().operatorToken();
    if (configuredToken == null || configuredToken.isBlank()) {
      throw new IllegalArgumentException("Unified rebuild requires an operator token");
    }
    this.operatorToken = configuredToken.getBytes(StandardCharsets.UTF_8);
  }

  /** Authenticates before stopping the source reader or changing any durable state. */
  @PostMapping("/rebuild")
  public UnifiedMarketDataRebuildService.RebuildResponse rebuild(
      @RequestHeader(value = OPERATOR_TOKEN_HEADER, required = false) String suppliedToken) {
    if (suppliedToken == null || !MessageDigest.isEqual(
        operatorToken, suppliedToken.getBytes(StandardCharsets.UTF_8))) {
      throw new ResponseStatusException(
          HttpStatus.UNAUTHORIZED, "Unified Market Data operator token is invalid");
    }
    return service.rebuild();
  }
}
