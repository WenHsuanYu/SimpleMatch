package com.simplematch.marketdata.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketreference.MatchingTopologyProfile;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.mock.env.MockEnvironment;

/** Strongly typed Market Data startup properties reject missing identity or invalid topology. */
class MarketDataApplicationTest {
  private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

  @Test
  void propertiesBindAndValidatePinnedIdentityTopologyAndMutualTls() {
    final var env = new MockEnvironment()
        .withProperty("simplematch.market-data.source.kafka.bootstrap", "localhost:9092")
        .withProperty("simplematch.market-data.source.kafka.group-id", "market-data-service")
        .withProperty(
            "simplematch.market-data.source.session.trading-session-id", "2026-12-01-regular")
        .withProperty("simplematch.market-data.source.session.trading-day", "2026-12-01")
        .withProperty(
            "simplematch.market-data.source.artifacts.market-reference-sha256", "a".repeat(64))
        .withProperty(
            "simplematch.market-data.source.artifacts.routing-algorithm-version",
            "stable-least-loaded-v1")
        .withProperty(
            "simplematch.market-data.source.artifacts.matching-image-digest",
            "sha256:" + "b".repeat(64))
        .withProperty("simplematch.market-data.grpc.port", "50053")
        .withProperty("simplematch.market-data.grpc.tls.certificate-path", "/tls/tls.crt")
        .withProperty("simplematch.market-data.grpc.tls.private-key-path", "/tls/tls.key")
        .withProperty("simplematch.market-data.grpc.tls.trust-certificate-path", "/tls/ca.crt");
    env.setConversionService(new ApplicationConversionService());

    final var missingGeneration = Binder.get(env)
        .bind("simplematch.market-data", MarketDataProperties.class).get();
    assertThat(validator.validate(missingGeneration))
        .anyMatch(v -> v.getPropertyPath().toString().equals("source.session.generationId"));

    final UUID generationId = UUID.randomUUID();
    env.setProperty(
        "simplematch.market-data.source.session.generation-id", generationId.toString());
    final var bound = Binder.get(env)
        .bind("simplematch.market-data", MarketDataProperties.class).get();
    assertThat(validator.validate(bound)).isEmpty();
    assertThat(bound.source().toRuntimeSource().generation().tradingSessionId())
        .isEqualTo("2026-12-01-regular");
    assertThat(bound.source().toRuntimeSource().generation().partitionCount()).isEqualTo(5);
    assertThat(bound.grpc().toRuntimeListener().port()).isEqualTo(50053);
    assertThat(bound.grpc().shutdownTimeout()).isEqualTo(Duration.ofSeconds(5));
    assertThat(bound.grpc().tls().certificatePath()).isEqualTo(Path.of("/tls/tls.crt"));
    assertThat(bound.source().polling().pollTimeout()).isEqualTo(Duration.ofMillis(250));
    assertThat(bound.source().polling().verificationPollTimeout())
        .isEqualTo(Duration.ofMillis(200));
    assertThat(bound.source().polling().maxPollRecords()).isEqualTo(50);
    assertThat(bound.source().polling().stopTimeout()).isEqualTo(Duration.ofSeconds(60));
    assertThat(bound.database().lockTimeout()).isEqualTo(Duration.ofSeconds(2));
    assertThat(bound.database().statementTimeout()).isEqualTo(Duration.ofSeconds(5));
    assertThat(bound.database().transactionTimeout()).isEqualTo(Duration.ofSeconds(10));
    assertThat(bound.database().queryTimeout()).isEqualTo(Duration.ofSeconds(2));
    assertThat(bound.startupTimeout()).isEqualTo(Duration.ofMinutes(2));

    env.setProperty("simplematch.market-data.source.session.topology-profile", "FIFTEEN_PARTITIONS");
    final var fifteen = Binder.get(env)
        .bind("simplematch.market-data", MarketDataProperties.class).get();
    assertThat(fifteen.source().session().topologyProfile())
        .isEqualTo(MatchingTopologyProfile.FIFTEEN_PARTITIONS);
    assertThat(fifteen.source().toRuntimeSource().generation().partitionCount()).isEqualTo(15);
    assertThat(fifteen.source().session().tradingDay()).isEqualTo(LocalDate.of(2026, 12, 1));

    env.setProperty("simplematch.market-data.source.session.topology-profile", "unsupported");
    assertThatThrownBy(() -> Binder.get(env)
        .bind("simplematch.market-data", MarketDataProperties.class))
        .isInstanceOf(BindException.class);
  }
}
