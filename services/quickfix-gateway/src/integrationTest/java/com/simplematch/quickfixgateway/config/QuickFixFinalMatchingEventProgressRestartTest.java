package com.simplematch.quickfixgateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.simplematch.config.delivery.CriticalDeliveryController;
import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.FixSessionMessageSender;
import com.simplematch.quickfixgateway.fix.OrderSessionRegistry;
import com.simplematch.quickfixgateway.matching.MatchingEventConsumerStatus;
import com.simplematch.quickfixgateway.matching.MatchingEventHealthIndicator;
import com.simplematch.quickfixgateway.store.JdbcFixDeliveryStore;
import java.time.Clock;
import java.util.Map;
import java.util.Set;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.transaction.support.TransactionTemplate;

/** Verifies restart restoration of the Gateway's durable final-event consumer state. */
class QuickFixFinalMatchingEventProgressRestartTest {
  private DriverManagerDataSource dataSource;

  @ParameterizedTest
  @EnumSource(MatchingTopologyProfile.class)
  void restartRestoresNextKafkaPositionFromDurableProgress(MatchingTopologyProfile profile) {
    final JdbcTemplate jdbcTemplate = migratedDatabase();
    final int partition = profile.partitionCount() - 1;
    final var transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    final var store = new JdbcFixDeliveryStore(jdbcTemplate, transactions, profile);
    assertThat(store.pinAndLoadPartitions("fixture-topic", Set.of(partition)))
        .isEqualTo(Map.of(partition, 0L));
    assertThat(jdbcTemplate.queryForObject(
        "SELECT COUNT(*) FROM quickfix_gateway.matching_consumer_progress", Integer.class))
        .isEqualTo(profile.partitionCount());
    assertThatThrownBy(() -> store.pinAndLoadPartitions("fixture-topic", Set.of(profile.partitionCount())))
        .isInstanceOf(IllegalArgumentException.class);
    final var otherProfile = profile == MatchingTopologyProfile.FIVE_PARTITIONS
        ? MatchingTopologyProfile.FIFTEEN_PARTITIONS : MatchingTopologyProfile.FIVE_PARTITIONS;
    final var other = new JdbcFixDeliveryStore(jdbcTemplate, transactions, otherProfile);
    assertThatThrownBy(() -> other.pinAndLoadPartitions("fixture-topic", Set.of(0)))
        .isInstanceOf(IllegalStateException.class);
    jdbcTemplate.update(
        """
        UPDATE quickfix_gateway.matching_consumer_progress
        SET last_processed_offset = 42, updated_at_unix_ms = 1000,
          last_event_id = decode(repeat('01', 20), 'hex')
        WHERE consumer_name = 'quickfix-final-matching-events' AND partition_id = ?
        """, partition);

    contextRunner(jdbcTemplate, profile)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(
                      context
                          .getBean(MatchingEventConsumerStatus.class)
                          .committedOffsets())
                  .containsEntry(partition, 43L);
              assertThat(context.getBean(JdbcFixDeliveryStore.class)
                  .pinAndLoadPartitions("fixture-topic", Set.of(partition)))
                  .isEqualTo(Map.of(partition, 43L));
              final var health =
                  context.getBean(MatchingEventHealthIndicator.class).health();
              assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
              assertThat(health.getDetails()).containsEntry("state", "SOURCE_UNVERIFIED");
            });
    contextRunner(jdbcTemplate, profile)
        .withPropertyValues("simplematch.quickfix-gateway.final-matching-events.enabled=false")
        .run(context -> {
          assertThat(context).hasNotFailed();
          final var health =
              context.getBean(MatchingEventHealthIndicator.class).health();
          assertThat(health.getStatus()).isEqualTo(Status.UP);
          assertThat(health.getDetails()).containsEntry("state", "DISABLED");
        });
  }

  @ParameterizedTest
  @EnumSource(MatchingTopologyProfile.class)
  void restartRestoresOpenQuarantine(MatchingTopologyProfile profile) {
    final JdbcTemplate jdbcTemplate = migratedDatabase();
    final int partition = profile.partitionCount() - 1;
    jdbcTemplate.update(
        """
        INSERT INTO quickfix_gateway.matching_consumer_quarantines (
          consumer_name, topic, partition_id, offset_value, payload_sha256,
          reason, status, quarantined_at_unix_ms
        ) VALUES (?, ?, ?, ?, ?, ?, 'QUARANTINED', ?)
        """,
        "quickfix-final-matching-events",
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
              final MatchingEventConsumerStatus status =
                  context.getBean(MatchingEventConsumerStatus.class);
              final CriticalDeliveryController controller =
                  context.getBean(CriticalDeliveryController.class);

              final var health =
                  context.getBean(MatchingEventHealthIndicator.class).health();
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

  private ApplicationContextRunner contextRunner(
      JdbcTemplate jdbcTemplate, MatchingTopologyProfile profile) {
    return new ApplicationContextRunner()
        .withUserConfiguration(GatewayMatchingEventConfiguration.class)
        .withPropertyValues(
            "simplematch.quickfix-gateway.data-plane-enabled=true",
            "simplematch.quickfix-gateway.final-matching-events.enabled=true")
        .withBean(JdbcTemplate.class, () -> jdbcTemplate)
        .withBean(JdbcClient.class, () -> JdbcClient.create(jdbcTemplate))
        .withBean(TransactionTemplate.class,
            () -> new TransactionTemplate(new DataSourceTransactionManager(dataSource)))
        .withBean(Clock.class, Clock::systemUTC)
        .withBean(KafkaProperties.class, KafkaProperties::new)
        .withBean(ConcurrentKafkaListenerContainerFactoryConfigurer.class,
            () -> mock(ConcurrentKafkaListenerContainerFactoryConfigurer.class))
        .withBean(ConsumerFactory.class, () -> mock(ConsumerFactory.class))
        .withBean(KafkaListenerEndpointRegistry.class,
            () -> mock(KafkaListenerEndpointRegistry.class))
        .withBean(MatchingTopologyProfile.class, () -> profile)
        .withBean(OrderSessionRegistry.class, OrderSessionRegistry::new)
        .withBean(FixSessionMessageSender.class, () -> (sessionId, message) -> {});
  }

  private DriverManagerDataSource newDataSource() {
    return PostgresTestDatabase.create("quickfix-gateway");
  }
}
