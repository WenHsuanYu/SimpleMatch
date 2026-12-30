package com.simplematch.marketdata.store;

import com.simplematch.marketdata.store.JdbcSourceLedger.Generation;
import com.simplematch.marketreference.MatchingTopologyProfile;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.UUID;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/** Strongly typed, startup-validated configuration boundary for Market Data runtime. */
@Validated
@ConfigurationProperties(prefix = "simplematch.market-data")
public record MarketDataProperties(
    @NotNull @Valid Source source,
    @NotNull @Valid Grpc grpc,
    @DefaultValue @NotNull @Valid Database database,
    @DefaultValue("2m") @NotNull Duration startupTimeout) {

  /** Source Kafka connection, pinned session/artifact identity, and polling settings. */
  public record Source(
      @NotNull @Valid Kafka kafka,
      @NotNull @Valid Session session,
      @NotNull @Valid PinnedArtifacts artifacts,
      @DefaultValue @NotNull @Valid Polling polling) {

    /** Kafka cluster bootstrap, consumer group, and proof timeout settings. */
    public record Kafka(
        @NotBlank String bootstrap,
        @NotBlank String groupId,
        @DefaultValue("30s") @NotNull Duration proofTimeout) {}

    /** Pinned trading-day generation identity and Matching topology profile. */
    public record Session(
        @NotNull UUID generationId,
        @NotBlank String tradingSessionId,
        @NotNull LocalDate tradingDay,
        @DefaultValue("FIVE_PARTITIONS") @NotNull MatchingTopologyProfile topologyProfile) {}

    /** Pinned market-reference artifact checksum, routing version, image digest, and file path. */
    public record PinnedArtifacts(
        @NotBlank String marketReferenceSha256,
        @NotBlank String routingAlgorithmVersion,
        @Pattern(regexp = "sha256:[0-9a-f]{64}") @NotBlank String matchingImageDigest,
        Path marketReferencePath) {}

    /** Tunable Kafka polling, verification polling, batch size, and shutdown stop budgets. */
    public record Polling(
        @DefaultValue("250ms") @NotNull Duration pollTimeout,
        @DefaultValue("200ms") @NotNull Duration verificationPollTimeout,
        @DefaultValue("50") @Min(1) int maxPollRecords,
        @DefaultValue("60s") @NotNull Duration stopTimeout) {}

    MarketDataRuntime.Source toRuntimeSource() {
      final var generation = new Generation(
          session.generationId(),
          session.tradingSessionId(),
          session.tradingDay(),
          artifacts.marketReferenceSha256(),
          artifacts.routingAlgorithmVersion(),
          session.topologyProfile().partitionCount());
      final var runtimePolling = new MarketDataRuntime.Polling(
          polling.pollTimeout(), polling.verificationPollTimeout(),
          polling.maxPollRecords(), polling.stopTimeout());
      final var runtimeKafka = new MarketDataRuntime.KafkaConnection(
          kafka.bootstrap(), kafka.groupId(), kafka.proofTimeout(), runtimePolling);
      return new MarketDataRuntime.Source(
          runtimeKafka, generation, artifacts.matchingImageDigest(),
          artifacts.marketReferencePath());
    }
  }

  /** Mutual-TLS gRPC listener and subscriber capacity properties. */
  public record Grpc(
      @Min(1) @Max(65535) int port,
      @NotNull @Valid Tls tls,
      @DefaultValue @NotNull @Valid Subscribers subscribers,
      @DefaultValue("5s") @NotNull Duration shutdownTimeout) {

    /** Server and trusted-client PEM file paths required for mutual TLS. */
    public record Tls(
        @NotNull Path certificatePath,
        @NotNull Path privateKeyPath,
        @NotNull Path trustCertificatePath) {}

    /** Bounded per-subscriber queue capacity and concurrent subscriber cap. */
    public record Subscribers(
        @DefaultValue("32") @Min(1) int queueCapacity,
        @DefaultValue("64") @Min(1) int maximumSubscribers) {}

    MarketDataRuntime.Listener toRuntimeListener() {
      return new MarketDataRuntime.Listener(
          port,
          new GrpcMarketDataServer.TlsIdentity(
              tls.certificatePath(), tls.privateKeyPath(), tls.trustCertificatePath()),
          new MarketDataRuntime.SubscriberBudget(
              subscribers.queueCapacity(), subscribers.maximumSubscribers()),
          shutdownTimeout);
    }
  }

  /** PostgreSQL server-side and JDBC query timeout bounds. */
  public record Database(
      @DefaultValue("2s") @NotNull Duration lockTimeout,
      @DefaultValue("5s") @NotNull Duration statementTimeout,
      @DefaultValue("10s") @NotNull Duration transactionTimeout,
      @DefaultValue("2s") @NotNull Duration queryTimeout) {

    MarketDataRuntime.DatabaseTimeouts toDatabaseTimeouts() {
      return new MarketDataRuntime.DatabaseTimeouts(
          new JdbcTransactionDeadline(lockTimeout, statementTimeout, transactionTimeout),
          queryTimeout);
    }
  }
}
