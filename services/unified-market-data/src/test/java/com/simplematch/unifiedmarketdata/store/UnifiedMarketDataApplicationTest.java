package com.simplematch.unifiedmarketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.OutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** The executable Local entry point must never accept a missing identity or TLS downgrade. */
class UnifiedMarketDataApplicationTest {
  @Test
  void offlineOperationRejectsExtraArgumentsBeforeTouchingInfrastructure() {
    try (var output = new PrintStream(OutputStream.nullOutputStream())) {
      assertThatThrownBy(() -> UnifiedMarketDataApplication.run(
          new String[]{"rebuild", "--force"}, Map.of(), new StringReader(""), output))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Usage");
    }
  }

  @Test
  void localBootstrapRequiresCompletePinnedIdentityRestrictedDatabaseAndMutualTls() {
    final var env = new HashMap<>(Map.ofEntries(
        Map.entry("SPRING_PROFILES_ACTIVE", "local"),
        Map.entry("SIMPLEMATCH_POSTGRES_DSN",
            "postgres://unified_market_data_runtime:fixture@127.0.0.1/simplematch"),
        Map.entry("SIMPLEMATCH_UNIFIED_GENERATION_ID", UUID.randomUUID().toString()),
        Map.entry("SIMPLEMATCH_TRADING_SESSION_ID", "2026-12-01-regular"),
        Map.entry("SIMPLEMATCH_TRADING_DAY", "2026-12-01"),
        Map.entry("SIMPLEMATCH_MARKET_REFERENCE_SHA256", "a".repeat(64)),
        Map.entry("SIMPLEMATCH_ROUTING_ALGORITHM_VERSION", "stable-least-loaded-v1"),
        Map.entry("SIMPLEMATCH_MATCHING_IMAGE_DIGEST", "sha256:" + "b".repeat(64)),
        Map.entry("SIMPLEMATCH_UNIFIED_KAFKA_BOOTSTRAP", "localhost:9092"),
        Map.entry("SIMPLEMATCH_UNIFIED_KAFKA_GROUP_ID", "unified-market-data"),
        Map.entry("SIMPLEMATCH_UNIFIED_GRPC_PORT", "50053"),
        Map.entry("SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED", "true"),
        Map.entry("SIMPLEMATCH_GRPC_SECURITY_CERTIFICATE_PATH", "/tls/tls.crt"),
        Map.entry("SIMPLEMATCH_GRPC_SECURITY_PRIVATE_KEY_PATH", "/tls/tls.key"),
        Map.entry("SIMPLEMATCH_GRPC_SECURITY_TRUST_CERTIFICATE_PATH", "/tls/ca.crt")));
    final var valid = UnifiedMarketDataApplication.Config.from(env);
    assertThat(valid.source().generation().tradingSessionId()).isEqualTo("2026-12-01-regular");
    assertThat(valid.listener().port()).isEqualTo(50053);

    env.put("SPRING_PROFILES_ACTIVE", "production");
    assertThatThrownBy(() -> UnifiedMarketDataApplication.Config.from(env))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Local");
    env.put("SPRING_PROFILES_ACTIVE", "local");

    env.put("SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED", "false");
    assertThatThrownBy(() -> UnifiedMarketDataApplication.Config.from(env))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("mutual TLS");
    env.put("SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED", "true");

    env.remove("SIMPLEMATCH_UNIFIED_GENERATION_ID");
    assertThatThrownBy(() -> UnifiedMarketDataApplication.Config.from(env))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("SIMPLEMATCH_UNIFIED_GENERATION_ID");
  }
}
