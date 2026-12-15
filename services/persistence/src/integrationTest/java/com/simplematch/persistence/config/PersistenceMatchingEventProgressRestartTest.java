package com.simplematch.persistence.config;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.persistence.kafka.PersistenceMatchingEventStatus;
import com.simplematch.persistence.kafka.PersistenceMatchingEventsHealthIndicator;
import com.simplematch.persistence.matching.MatchingEventPersistenceHandler;
import com.simplematch.persistence.matching.MatchingEventPersistenceOutcome;
import com.simplematch.persistence.store.JdbcMatchingEventStore;
import java.time.Clock;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Verifies restart restoration of Persistence's durable critical-consumer state. */
class PersistenceMatchingEventProgressRestartTest {
  @Test
  void restartRestoresNextKafkaPositionFromDurableProgress() {
    final DriverManagerDataSource dataSource = newDataSource();
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("persistence")
        .defaultSchema("persistence")
        .locations("classpath:db/migration/persistence")
        .load()
        .migrate();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    jdbcTemplate.update(
        """
        INSERT INTO persistence.matching_consumer_progress (
          consumer_name, partition_id, last_processed_offset, updated_at_unix_ms
        ) VALUES ('persistence-matching-events', 3, 42, 1000)
        """);

    contextRunner(jdbcTemplate)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(context.getBean(PersistenceMatchingEventStatus.class).committedOffsets())
                  .containsEntry(3, 43L);
              final var health =
                  context.getBean(PersistenceMatchingEventsHealthIndicator.class).health();
              assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
              assertThat(health.getDetails()).containsEntry("state", "SOURCE_UNVERIFIED");
            });
    contextRunner(jdbcTemplate)
        .withPropertyValues("simplematch.persistence.matching-events.enabled=false")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var health =
              context.getBean(PersistenceMatchingEventsHealthIndicator.class).health();
          assertThat(health.getStatus()).isEqualTo(Status.UP);
          assertThat(health.getDetails()).containsEntry("state", "DISABLED");
        });
  }

  @Test
  void restartRestoresOpenQuarantine() {
    final DriverManagerDataSource dataSource = newDataSource();
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("persistence")
        .defaultSchema("persistence")
        .locations("classpath:db/migration/persistence")
        .load()
        .migrate();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    jdbcTemplate.update(
        """
        INSERT INTO persistence.matching_consumer_quarantines (
          consumer_name, topic, partition_id, offset_value, payload_sha256,
          reason, status, quarantined_at_unix_ms
        ) VALUES (?, ?, ?, ?, ?, ?, 'QUARANTINED', ?)
        """,
        "persistence-matching-events",
        "matching.events",
        3,
        42L,
        new byte[32],
        "fixture failure",
        1000L);

    contextRunner(jdbcTemplate)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              final DeliveryPosition blocked =
                  new DeliveryPosition("matching.events", 3, 42L);
              final PersistenceMatchingEventStatus status =
                  context.getBean(PersistenceMatchingEventStatus.class);
              final CriticalDeliveryController controller =
                  context.getBean(CriticalDeliveryController.class);

              final var health =
                  context.getBean(PersistenceMatchingEventsHealthIndicator.class).health();
              assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
              assertThat(health.getDetails()).containsEntry("state", "QUARANTINED");
              assertThat(status.quarantinePosition()).contains(blocked);
              assertThat(controller.isPaused(blocked.topicPartition())).isTrue();
              assertThat(controller.pausedOffset(blocked.topicPartition())).hasValue(42L);
            });
  }

  private ApplicationContextRunner contextRunner(JdbcTemplate jdbcTemplate) {
    return new ApplicationContextRunner()
        .withInitializer(
            context ->
                context
                    .getBeanFactory()
                    .setConversionService(ApplicationConversionService.getSharedInstance()))
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(PersistenceMatchingEventConsumerConfiguration.class)
        .withPropertyValues(
            "simplematch.persistence.matching-events.enabled=true",
            "simplematch.matching.topology-profile=LOCAL_5_400",
            "spring.kafka.bootstrap-servers=localhost:65535",
            "spring.kafka.consumer.group-id=persistence-matching-events")
        .withBean(JdbcTemplate.class, () -> jdbcTemplate)
        .withBean(Clock.class, Clock::systemUTC)
        .withBean(JdbcMatchingEventStore.class, () -> new JdbcMatchingEventStore(jdbcTemplate))
        .withBean(
            MatchingEventPersistenceHandler.class,
            () ->
                (envelope, partition, offset) -> MatchingEventPersistenceOutcome.APPLIED);
  }

  private DriverManagerDataSource newDataSource() {
    return PostgresTestDatabase.create("persistence");
  }
}
