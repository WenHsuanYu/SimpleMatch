package com.simplematch.accountservice.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.simplematch.accountservice.authority.AccountAuthorityReader;
import com.simplematch.accountservice.matching.MatchingEventStatus;
import com.simplematch.accountservice.matching.MatchingEventsHealthIndicator;
import com.simplematch.accountservice.matching.MatchingEventHandler;
import com.simplematch.accountservice.matching.MatchingEventOutcome;
import com.simplematch.accountservice.store.JdbcAccountAuthorityReader;
import com.simplematch.accountservice.store.JdbcMatchingEventInbox;
import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Clock;
import java.util.Map;
import java.util.Set;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies restart restoration of Account's durable critical-consumer state. */
class AccountFinalMatchingEventProgressRestartTest {
  @ParameterizedTest
  @CsvSource({"0, FIVE_PARTITIONS", "14, FIFTEEN_PARTITIONS"})
  void restartRestoresNextKafkaPositionFromDurableProgress(
      int partition, MatchingTopologyProfile profile) {
    final DriverManagerDataSource dataSource = newDataSource();
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("account_service")
        .defaultSchema("account_service")
        .locations("classpath:db/migration/account-service")
        .load()
        .migrate();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    final var initialInbox = new JdbcMatchingEventInbox(jdbcTemplate,
        new TransactionTemplate(new DataSourceTransactionManager(dataSource)), profile);
    initialInbox.pinAndLoadPartitions("fixture-topic", Set.of(partition));
    jdbcTemplate.update(
        """
        UPDATE account_service.matching_event_consumer_progress
        SET last_processed_offset = 42, updated_at_unix_ms = 1000, last_event_id = ?
        WHERE consumer_name = 'account-final-matching-events' AND partition_id = ?
        """, new byte[20], partition);

    contextRunner(jdbcTemplate, profile)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(context.getBean(JdbcMatchingEventInbox.class)
                  .pinAndLoadPartitions("fixture-topic", Set.of(partition)))
                  .isEqualTo(Map.of(partition, 43L));
              assertThat(
                      context
                          .getBean(MatchingEventStatus.class)
                          .committedOffsets())
                  .containsEntry(partition, 43L);
              final var health =
                  context.getBean(MatchingEventsHealthIndicator.class).health();
              assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
              assertThat(health.getDetails()).containsEntry("state", "SOURCE_UNVERIFIED");
            });
    contextRunner(jdbcTemplate, profile)
        .withPropertyValues("simplematch.account-service.final-matching-events.enabled=false")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var health =
              context.getBean(MatchingEventsHealthIndicator.class).health();
          assertThat(health.getStatus()).isEqualTo(Status.UP);
          assertThat(health.getDetails()).containsEntry("state", "DISABLED");
        });
  }

  @ParameterizedTest
  @CsvSource({"0, FIVE_PARTITIONS", "14, FIFTEEN_PARTITIONS"})
  void restartRestoresOpenQuarantine(int partition, MatchingTopologyProfile profile) {
    final DriverManagerDataSource dataSource = newDataSource();
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("account_service")
        .defaultSchema("account_service")
        .locations("classpath:db/migration/account-service")
        .load()
        .migrate();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    jdbcTemplate.update(
        """
        INSERT INTO account_service.matching_event_consumer_quarantines (
          consumer_name, topic, partition_id, offset_value, payload_sha256,
          reason, status, quarantined_at_unix_ms
        ) VALUES (?, ?, ?, ?, ?, ?, 'QUARANTINED', ?)
        """,
        "account-final-matching-events",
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
                context.getBeanFactory()
                    .setConversionService(ApplicationConversionService.getSharedInstance()))
        .withUserConfiguration(AccountFinalMatchingEventConsumerConfiguration.class)
        .withPropertyValues(
            "simplematch.account-service.trading-day=2026-08-17",
            "simplematch.account-service.final-matching-events.enabled=true",
            "simplematch.matching.topology-profile=" + profile.name())
        .withBean(JdbcTemplate.class, () -> jdbcTemplate)
        .withBean(AccountAuthorityReader.class, () -> new JdbcAccountAuthorityReader(jdbcTemplate))
        .withBean(Clock.class, Clock::systemUTC)
        .withBean(KafkaProperties.class, KafkaProperties::new)
        .withBean(ConcurrentKafkaListenerContainerFactoryConfigurer.class,
            () -> mock(ConcurrentKafkaListenerContainerFactoryConfigurer.class))
        .withBean(ConsumerFactory.class, () -> mock(ConsumerFactory.class))
        .withBean(KafkaListenerEndpointRegistry.class,
            () -> mock(KafkaListenerEndpointRegistry.class))
        .withBean(TransactionTemplate.class,
            () -> new TransactionTemplate(new DataSourceTransactionManager(
                jdbcTemplate.getDataSource())))
        .withBean(JdbcMatchingEventInbox.class)
        .withBean(
            MatchingEventHandler.class,
            () ->
                (command, position) -> MatchingEventOutcome.APPLIED);
  }

  private DriverManagerDataSource newDataSource() {
    return PostgresTestDatabase.create("account-service");
  }
}
