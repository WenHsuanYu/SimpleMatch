package com.simplematch.quickfixgateway.fix;

import com.simplematch.contracts.v2.V2Identifiers;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Trusted provisioned ownership facts for a securities firm. */
public record FixClient(String clientId, Set<String> brokerCodes, Set<String> accountIds) {
  private static final Pattern BROKER_CODE = Pattern.compile("[A-Z0-9]{4}");
  /** Normalizes Account UUIDs and rejects incomplete ownership configuration. */
  public FixClient {
    if (clientId == null || clientId.isBlank()) {
      throw new IllegalArgumentException("FIX Client identity is required");
    }
    brokerCodes = Set.copyOf(Objects.requireNonNull(brokerCodes));
    if (brokerCodes.isEmpty() || brokerCodes.stream().anyMatch(code -> !isBrokerCode(code))) {
      throw new IllegalArgumentException("FIX Client requires valid broker codes");
    }
    accountIds = Objects.requireNonNull(accountIds).stream()
        .map(value -> V2Identifiers.AccountId.parse(value).value().toString())
        .collect(Collectors.toUnmodifiableSet());
    if (accountIds.isEmpty()) {
      throw new IllegalArgumentException("FIX Client requires owned Accounts");
    }
  }

  static boolean isBrokerCode(String code) {
    return code != null && BROKER_CODE.matcher(code).matches();
  }
}
