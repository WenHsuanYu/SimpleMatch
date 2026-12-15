package com.simplematch.unifiedmarketdata.store;

import com.simplematch.config.PostgresJdbcUrl;
import com.simplematch.unifiedmarketdata.store.JdbcUnifiedSourceLedger.Generation;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.postgresql.ds.PGSimpleDataSource;

/** Local-only entry point for one restricted, source-backed Unified Market Data owner. */
public final class UnifiedMarketDataApplication {
  private static final String RUNTIME_ROLE = "unified_market_data_runtime";
  private static final Duration STARTUP_TIMEOUT = Duration.ofMinutes(2);

  private UnifiedMarketDataApplication() {}

  /** Exits on a source failure instead of leaving an unaudited public stream running. */
  public static void main(String[] args) throws Exception {
    run(args, System.getenv(), new InputStreamReader(System.in, StandardCharsets.UTF_8),
        System.out);
  }

  /** One runtime command (no arguments) or one explicitly confirmed Local offline rebuild. */
  static void run(String[] args, Map<String, String> environment, Reader confirmation,
      PrintStream output) throws Exception {
    Objects.requireNonNull(args, "arguments");
    if (args.length == 1 && "rebuild".equals(args[0])) {
      UnifiedOfflineRebuild.execute(environment, confirmation, output);
      return;
    }
    if (args.length != 0) {
      throw new IllegalArgumentException("Usage: unified-market-data [rebuild]");
    }
    final var config = Config.from(environment);
    try (var telemetry = UnifiedRuntimeTelemetry.open(environment);
        var database = openRuntimeDatabase(config.postgresDsn())) {
      try (var identity = database.getConnection()) {
        requireRuntimePrincipal(identity);
      }
      try (var runtime = UnifiedMarketDataRuntime.start(config.source(), config.listener(),
          database, STARTUP_TIMEOUT, telemetry)) {
        final var shutdown = Thread.ofPlatform()
            .name("unified-market-data-shutdown").unstarted(() -> {
              try {
                runtime.close();
              } finally {
                telemetry.close();
              }
            });
        Runtime.getRuntime().addShutdownHook(shutdown);
        runtime.awaitTermination();
      }
    }
  }

  static HikariDataSource openRuntimeDatabase(String dsn) {
    final var direct = openPhysicalDatabase(dsn);
    final var pool = new HikariConfig();
    pool.setDataSource(direct);
    pool.setSchema("unified_market_data");
    pool.setMaximumPoolSize(4);
    pool.setMinimumIdle(0);
    pool.setConnectionTimeout(2_000);
    pool.setPoolName("unified-market-data-hikari");
    return new HikariDataSource(pool);
  }

  static PGSimpleDataSource openPhysicalDatabase(String dsn) {
    final var parsed = PostgresJdbcUrl.parse(dsn);
    final var direct = new PGSimpleDataSource();
    direct.setUrl(parsed.jdbcUrl());
    // Preserve pgjdbc URL-query precedence over separately supplied credentials.
    if (direct.getUser() == null && parsed.username() != null) {
      direct.setUser(parsed.username());
    }
    if (direct.getPassword() == null && parsed.password() != null) {
      direct.setPassword(parsed.password());
    }
    return direct;
  }

  static void requireRuntimePrincipal(Connection connection) throws SQLException {
    try (var query = connection.prepareStatement("SELECT session_user, current_user")) {
      query.setQueryTimeout(2);
      try (var identity = query.executeQuery()) {
        if (!identity.next() || !RUNTIME_ROLE.equals(identity.getString(1))
            || !RUNTIME_ROLE.equals(identity.getString(2))) {
          throw new IllegalStateException(
              "Unified Market Data requires its dedicated non-migrator runtime principal");
        }
      }
    }
  }

  /** Validated, Local-only startup identity; hides the secret DSN from record toString. */
  static final class Config {
    private final String postgresDsn;
    private final UnifiedMarketDataRuntime.Source source;
    private final UnifiedMarketDataRuntime.Listener listener;

    private Config(String postgresDsn, UnifiedMarketDataRuntime.Source source,
        UnifiedMarketDataRuntime.Listener listener) {
      this.postgresDsn = postgresDsn;
      this.source = source;
      this.listener = listener;
    }

    static Config from(Map<String, String> environment) {
      Objects.requireNonNull(environment, "environment");
      if (!"local".equals(required(environment, "SPRING_PROFILES_ACTIVE"))) {
        throw new IllegalArgumentException("Unified runtime is authorized for Local only");
      }
      if (!"true".equalsIgnoreCase(
          required(environment, "SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED"))) {
        throw new IllegalArgumentException("Unified runtime requires mutual TLS");
      }
      final var source = sourceFrom(environment);
      final var port = Integer.parseInt(
          required(environment, "SIMPLEMATCH_UNIFIED_GRPC_PORT"));
      if (port == 0) {
        throw new IllegalArgumentException("Unified Local gRPC port cannot be zero");
      }
      final var listener = new UnifiedMarketDataRuntime.Listener(port,
          Path.of(required(environment, "SIMPLEMATCH_GRPC_SECURITY_CERTIFICATE_PATH")),
          Path.of(required(environment, "SIMPLEMATCH_GRPC_SECURITY_PRIVATE_KEY_PATH")),
          Path.of(required(environment, "SIMPLEMATCH_GRPC_SECURITY_TRUST_CERTIFICATE_PATH")),
          32, 64);
      return new Config(required(environment, "SIMPLEMATCH_POSTGRES_DSN"), source, listener);
    }

    static UnifiedMarketDataRuntime.Source sourceFrom(Map<String, String> environment) {
      Objects.requireNonNull(environment, "environment");
      if (!"local".equals(required(environment, "SPRING_PROFILES_ACTIVE"))) {
        throw new IllegalArgumentException("Unified source is authorized for Local only");
      }
      final var generation = new Generation(
          UUID.fromString(required(environment, "SIMPLEMATCH_UNIFIED_GENERATION_ID")),
          required(environment, "SIMPLEMATCH_TRADING_SESSION_ID"),
          LocalDate.parse(required(environment, "SIMPLEMATCH_TRADING_DAY")),
          required(environment, "SIMPLEMATCH_MARKET_REFERENCE_SHA256"),
          required(environment, "SIMPLEMATCH_ROUTING_ALGORITHM_VERSION"));
      final var source = new UnifiedMarketDataRuntime.Source(
          required(environment, "SIMPLEMATCH_UNIFIED_KAFKA_BOOTSTRAP"),
          required(environment, "SIMPLEMATCH_UNIFIED_KAFKA_GROUP_ID"), generation,
          required(environment, "SIMPLEMATCH_MATCHING_IMAGE_DIGEST"),
          Duration.ofSeconds(30));
      return source;
    }

    String postgresDsn() {
      return postgresDsn;
    }

    UnifiedMarketDataRuntime.Source source() {
      return source;
    }

    UnifiedMarketDataRuntime.Listener listener() {
      return listener;
    }

    static String required(Map<String, String> environment, String key) {
      final var value = environment.get(key);
      if (value == null || value.isBlank()) {
        throw new IllegalArgumentException("Missing required Local configuration: " + key);
      }
      return value;
    }
  }
}
