package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.FixSessionMessageSender;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.matching.QuickFixFinalMatchingEventStatus;
import com.simplematch.quickfixgateway.matching.QuickFixFinalMatchingEventsHealthIndicator;
import java.time.Clock;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;

/** Verifies restart restoration of the Gateway's durable final-event consumer state. */
class QuickFixFinalMatchingEventProgressRestartTest {
  private DriverManagerDataSource dataSource;

  @Test
  void restartRestoresNextKafkaPositionFromDurableProgress() {
    final JdbcTemplate jdbcTemplate = migratedDatabase();
    jdbcTemplate.update(
        """
        INSERT INTO quickfix_gateway.matching_consumer_progress (
          consumer_name, partition_id, last_processed_offset, updated_at_unix_ms
        ) VALUES ('quickfix-final-matching-events', 2, 42, 1000)
        """);

    contextRunner(jdbcTemplate)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(
                      context
                          .getBean(QuickFixFinalMatchingEventStatus.class)
                          .committedOffsets())
                  .containsEntry(2, 43L);
              final var health =
                  context.getBean(QuickFixFinalMatchingEventsHealthIndicator.class).health();
              assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
              assertThat(health.getDetails()).containsEntry("state", "SOURCE_UNVERIFIED");
            });
    contextRunner(jdbcTemplate)
        .withPropertyValues("simplematch.quickfix-gateway.final-matching-events.enabled=false")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var health =
              context.getBean(QuickFixFinalMatchingEventsHealthIndicator.class).health();
          assertThat(health.getStatus()).isEqualTo(Status.UP);
          assertThat(health.getDetails()).containsEntry("state", "DISABLED");
        });
  }

  @Test
  void restartRestoresOpenQuarantine() {
    final JdbcTemplate jdbcTemplate = migratedDatabase();
    jdbcTemplate.update(
        """
        INSERT INTO quickfix_gateway.matching_consumer_quarantines (
          consumer_name, topic, partition_id, offset_value, payload_sha256,
          reason, status, quarantined_at_unix_ms
        ) VALUES (?, ?, ?, ?, ?, ?, 'QUARANTINED', ?)
        """,
        "quickfix-final-matching-events",
        "matching.events",
        2,
        42L,
        new byte[32],
        "fixture failure",
        1000L);

    contextRunner(jdbcTemplate)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              final DeliveryPosition blocked =
                  new DeliveryPosition("matching.events", 2, 42L);
              final QuickFixFinalMatchingEventStatus status =
                  context.getBean(QuickFixFinalMatchingEventStatus.class);
              final CriticalDeliveryController controller =
                  context.getBean(CriticalDeliveryController.class);

              final var health =
                  context.getBean(QuickFixFinalMatchingEventsHealthIndicator.class).health();
              assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
              assertThat(health.getDetails()).containsEntry("state", "QUARANTINED");
              assertThat(status.quarantinePosition()).contains(blocked);
              assertThat(controller.isPaused(blocked.topicPartition())).isTrue();
              assertThat(controller.pausedOffset(blocked.topicPartition())).hasValue(42L);
            });
  }

  private JdbcTemplate migratedDatabase() {
    dataSource = newDataSource();
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("quickfix_gateway")
        .defaultSchema("quickfix_gateway")
        .locations("classpath:db/migration/quickfix-gateway")
        .load()
        .migrate();
    return new JdbcTemplate(dataSource);
  }

  private ApplicationContextRunner contextRunner(JdbcTemplate jdbcTemplate) {
    return new ApplicationContextRunner()
        .withUserConfiguration(QuickFixGatewayFinalMatchingEventConfiguration.class)
        .withPropertyValues(
            "simplematch.quickfix-gateway.data-plane-enabled=true",
            "simplematch.quickfix-gateway.final-matching-events.enabled=true")
        .withBean(JdbcTemplate.class, () -> jdbcTemplate)
        .withBean(Clock.class, Clock::systemUTC)
        .withBean(KafkaProperties.class, KafkaProperties::new)
        .withBean(ConcurrentKafkaListenerContainerFactoryConfigurer.class,
            () -> mock(ConcurrentKafkaListenerContainerFactoryConfigurer.class))
        .withBean(ConsumerFactory.class, () -> mock(ConsumerFactory.class))
        .withBean(KafkaListenerEndpointRegistry.class,
            () -> mock(KafkaListenerEndpointRegistry.class))
        .withBean(
            MatchingTopologyProfile.class, () -> MatchingTopologyProfile.LOCAL_5_400)
        .withBean(OrderSessionRegistry.class, OrderSessionRegistry::new)
        .withBean(FixSessionMessageSender.class, () -> (sessionId, message) -> {});
  }

  private DriverManagerDataSource newDataSource() {
    return PostgresTestDatabase.create("quickfix-gateway");
  }
}
