package com.simplematch.config;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.core.env.MapPropertySource;
import org.springframework.mock.env.MockEnvironment;

class EnvironmentConfigurationValidatorTest {
  private static final String SECURE_POSTGRES_DSN =
      "jdbc:postgresql://postgres/simplematch?sslmode=verify-full&sslrootcert=/etc/simplematch/"
          + "postgres-tls/ca.crt";
  private final EnvironmentConfigurationValidator validator =
      new EnvironmentConfigurationValidator();

  @Test
  void rejectsMultipleEnvironmentProfiles() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("local", "test");

    assertThatThrownBy(() -> validator.validate(environment, "local"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Exactly one");
  }

  @Test
  void rejectsEnvironmentValueThatDoesNotMatchTheActiveProfile() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("test");

    assertThatThrownBy(() -> validator.validate(environment, "local"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("must match");
  }

  @Test
  void stagingRequiresConfigMapAndSecretInputs() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("staging");
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-configmap: simplematch-platform-config",
                Map.of("simplematch.kafka.brokers", "kafka:9092")));

    assertThatThrownBy(() -> validator.validate(environment, "staging"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Kubernetes Secret");
  }

  @Test
  void rejectsConfigMapAndSecretKeyConflicts() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("staging");
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-configmap: simplematch-platform-config",
                Map.of("simplematch.kafka.brokers", "kafka:9092")));
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-secrets: simplematch-runtime-secrets",
                Map.of(
                    "simplematch.kafka.brokers", "secret-kafka:9092",
                    "simplematch.postgres.dsn", SECURE_POSTGRES_DSN)));

    assertThatThrownBy(() -> validator.validate(environment, "staging"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("disjoint key ownership");
  }

  @Test
  void acceptsDisjointStagingSourcesWithDatabaseDsnFromSecret() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("staging");
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-configmap: simplematch-platform-config",
                Map.of("simplematch.kafka.brokers", "kafka:9092")));
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-secrets: simplematch-runtime-secrets",
                Map.of("simplematch.postgres.dsn", SECURE_POSTGRES_DSN)));

    validator.validate(environment, "staging");
  }

  @Test
  void recognizesKubernetesPropertySourcesByTypeWhenTheirNamesAreOpaque() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("staging");
    environment
        .getPropertySources()
        .addFirst(
            new KubernetesConfigMapSource(
                "applicationConfig: [classpath:/application-staging.yaml]",
                Map.of("simplematch.kafka.brokers", "kafka:9092")));
    environment
        .getPropertySources()
        .addFirst(
            new KubernetesSecretSource(
                "applicationConfig: [classpath:/application-secrets.yaml]",
                Map.of("simplematch.postgres.dsn", SECURE_POSTGRES_DSN)));

    validator.validate(environment, "staging");
  }

  @Test
  void acceptsTheDocumentedPostgresDsnSecretKey() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("production");
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-configmap: simplematch-platform-config",
                Map.of("simplematch.kafka.brokers", "kafka:9092")));
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-secrets: simplematch-runtime-secrets",
                Map.of("postgres_dsn", SECURE_POSTGRES_DSN)));
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "environment", Map.of("simplematch.postgres.dsn", SECURE_POSTGRES_DSN)));

    validator.validate(environment, "production");
  }

  @Test
  void rejectsAnEffectivePostgresDsnThatDiffersFromTheSecret() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("staging");
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-configmap: simplematch-platform-config",
                Map.of("simplematch.kafka.brokers", "kafka:9092")));
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-secrets: simplematch-runtime-secrets",
                Map.of("postgres_dsn", SECURE_POSTGRES_DSN)));
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "environment",
                Map.of("simplematch.postgres.dsn", "jdbc:postgresql://untrusted/simplematch")));

    assertThatThrownBy(() -> validator.validate(environment, "staging"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("must exactly match the Kubernetes Secret value");
  }

  @Test
  void rejectsStagingDsnWithoutVerifiedPostgresTls() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("staging");
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-configmap: simplematch-platform-config",
                Map.of("simplematch.kafka.brokers", "kafka:9092")));
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "kubernetes-secrets: simplematch-runtime-secrets",
                Map.of("simplematch.postgres.dsn", "jdbc:postgresql://postgres/simplematch")));

    assertThatThrownBy(() -> validator.validate(environment, "staging"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("sslmode=verify-full");
  }

  @Test
  void rejectsInvalidTaiwanMarketDefaults() {
    final MockEnvironment environment = new MockEnvironment();
    environment.setActiveProfiles("local");
    final PlatformCapabilityValidator capabilityValidator =
        new PlatformCapabilityValidator(
            environment,
            validator,
            new EnvironmentProperties("local"),
            new KafkaProperties(null, null, null),
            new ObservabilityProperties(null, null),
            new MarketProperties("USD", "America/New_York"));

    assertThatThrownBy(capabilityValidator::validate)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("TWD");
  }

  @Test
  void rejectsNonPositiveKafkaPartitionCounts() {
    final KafkaProperties.PartitionsProperties partitions =
        new KafkaProperties.PartitionsProperties(0, 15);

    assertThatThrownBy(
            () -> PlatformSettingsValidator.validate(new KafkaProperties(null, null, partitions)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("partition counts");
  }

  @ParameterizedTest
  @ValueSource(ints = {4, 15})
  void rejectsMatchingPartitionCountsOutsideTheFiveOwnerTopology(int count) {
    final var partitions = new KafkaProperties.PartitionsProperties(count, 5);

    assertThatThrownBy(
            () -> PlatformSettingsValidator.validate(new KafkaProperties(null, null, partitions)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("exactly 5");
  }

  @Test
  void rejectsPrometheusPortsOutsideTheValidRange() {
    final ObservabilityProperties.PrometheusProperties prometheus =
        new ObservabilityProperties.PrometheusProperties(65_536);

    assertThatThrownBy(
            () ->
                PlatformSettingsValidator.validate(
                    new ObservabilityProperties(null, prometheus)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Prometheus port");
  }

  private static final class KubernetesConfigMapSource extends MapPropertySource {
    private KubernetesConfigMapSource(String name, Map<String, Object> source) {
      super(name, source);
    }
  }

  private static final class KubernetesSecretSource extends MapPropertySource {
    private KubernetesSecretSource(String name, Map<String, Object> source) {
      super(name, source);
    }
  }
}
