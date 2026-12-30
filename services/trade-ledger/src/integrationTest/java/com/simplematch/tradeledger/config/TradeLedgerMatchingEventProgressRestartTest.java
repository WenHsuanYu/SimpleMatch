package com.simplematch.tradeledger.config;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.tradeledger.kafka.MatchingEventStatus;
import com.simplematch.tradeledger.kafka.MatchingEventsHealthIndicator;
import com.simplematch.tradeledger.matching.MatchingEventPersistenceHandler;
import com.simplematch.tradeledger.matching.MatchingEventPersistenceOutcome;
import com.simplematch.tradeledger.store.JdbcMatchingEventStore;
import java.time.Clock;
import java.util.Map;
import java.util.Set;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;

/** Verifies restart restoration of Trade Ledger's durable critical-consumer state. */
class TradeLedgerMatchingEventProgressRestartTest {
  @ParameterizedTest
  @CsvSource({"3, FIVE_PARTITIONS", "14, FIFTEEN_PARTITIONS"})
  void restartRestoresNextKafkaPositionFromDurableProgress(
      int partition, MatchingTopologyProfile profile) {
    final DriverManagerDataSource dataSource = newDataSource();
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("persistence")
        .defaultSchema("persistence")
        .locations("classpath:db/migration/trade-ledger")
        .load()
        .migrate();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    final var initialStore = new JdbcMatchingEventStore(jdbcTemplate,
        new DataSourceTransactionManager(dataSource), profile);
    initialStore.pinAndLoadPartitions("fixture-topic", Set.of(partition));
    jdbcTemplate.update(
        """
        UPDATE persistence.matching_consumer_progress
        SET last_processed_offset = 42, updated_at_unix_ms = 1000, last_event_id = ?
        WHERE consumer_name = 'persistence-matching-events' AND partition_id = ?
        """, new byte[20], partition);

    contextRunner(jdbcTemplate, profile)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(context.getBean(JdbcMatchingEventStore.class)
                  .pinAndLoadPartitions("fixture-topic", Set.of(partition)))
                  .isEqualTo(Map.of(partition, 43L));
              assertThat(context.getBean(MatchingEventStatus.class).committedOffsets())
                  .containsEntry(partition, 43L);
              final var health =
                  context.getBean(MatchingEventsHealthIndicator.class).health();
              assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
              assertThat(health.getDetails()).containsEntry("state", "SOURCE_UNVERIFIED");
            });
    contextRunner(jdbcTemplate, profile)
        .withPropertyValues("simplematch.trade-ledger.matching-events.enabled=false")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var health =
              context.getBean(MatchingEventsHealthIndicator.class).health();
          assertThat(health.getStatus()).isEqualTo(Status.UP);
          assertThat(health.getDetails()).containsEntry("state", "DISABLED");
        });
  }

  @ParameterizedTest
  @CsvSource({"3, FIVE_PARTITIONS", "14, FIFTEEN_PARTITIONS"})
  void restartRestoresOpenQuarantine(int partition, MatchingTopologyProfile profile) {
    final DriverManagerDataSource dataSource = newDataSource();
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("persistence")
        .defaultSchema("persistence")
        .locations("classpath:db/migration/trade-ledger")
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
        partition,
        42L,
        new byte[32],
        "fixture failure",
        1000L);

    contextRunner(jdbcTemplate, profile)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              final DeliveryPosition blocked =
                  new DeliveryPosition("matching.events", partition, 42L);
              final MatchingEventStatus status =
                  context.getBean(MatchingEventStatus.class);
              final CriticalDeliveryController controller =
                  context.getBean(CriticalDeliveryController.class);

              final var health =
                  context.getBean(MatchingEventsHealthIndicator.class).health();
              assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
              assertThat(health.getDetails()).containsEntry("state", "QUARANTINED");
              assertThat(status.quarantinePosition()).contains(blocked);
              assertThat(controller.isPaused(blocked.topicPartition())).isTrue();
              assertThat(controller.pausedOffset(blocked.topicPartition())).hasValue(42L);
            });
  }

  private ApplicationContextRunner contextRunner(
      JdbcTemplate jdbcTemplate, MatchingTopologyProfile profile) {
    return new ApplicationContextRunner()
        .withInitializer(
            context ->
                context
                    .getBeanFactory()
                    .setConversionService(ApplicationConversionService.getSharedInstance()))
        .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
        .withUserConfiguration(TradeLedgerMatchingEventConsumerConfiguration.class)
        .withPropertyValues(
            "simplematch.trade-ledger.matching-events.enabled=true",
            "simplematch.matching.topology-profile=" + profile.name(),
            "spring.kafka.bootstrap-servers=localhost:65535",
            "spring.kafka.consumer.group-id=persistence-matching-events")
        .withBean(JdbcTemplate.class, () -> jdbcTemplate)
        .withBean(Clock.class, Clock::systemUTC)
        .withBean(PlatformTransactionManager.class,
            () -> new DataSourceTransactionManager(jdbcTemplate.getDataSource()))
        .withBean(JdbcMatchingEventStore.class)
        .withBean(
            MatchingEventPersistenceHandler.class,
            () ->
                (envelope, position) -> MatchingEventPersistenceOutcome.APPLIED);
  }

  private DriverManagerDataSource newDataSource() {
    return PostgresTestDatabase.create("trade-ledger");
  }
}
